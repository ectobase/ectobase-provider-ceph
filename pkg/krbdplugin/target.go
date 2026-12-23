// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// A read-write migration target's staging (writer handoff, design §4.24).
//
// Stage maps the image read-only: no exclusive lock, no watch, so the
// source keeps its exclusive mapping and its authority. Over that
// mapping it makes a device-mapper device, ectobase-<attachment>, with a
// read-write linear table: the hypervisor opens /dev/mapper/<it> as it
// receives the guest, which writes nothing while paused. The target's
// cephx user has read-only caps until the backend's Promote (rbdruntime)
// excludes the old writer and upgrades them. Stage holds the target's
// key in the kernel's keyring (HoldKey) for the Promote.
//
// Promote maps the image read-write and exclusive with that key, which
// takes the exclusive lock (a lock held by anyone else, or caps not yet
// upgraded, fails the map: the backend's Promote has not handed the
// volume over, and the Promote answers Unavailable), then swaps the dm
// device onto it: suspend (I/O queues), load the linear table over the
// read-write mapping, resume; the hypervisor's file descriptor never
// changes. It verifies the table and unmaps the read-only mapping. Every
// step is checked against the kernel's state first, so a Promote again
// after a crash anywhere finishes the swap; it never resumes the device
// onto a table it did not verify to be the read-write mapping of this
// attachment's image.
//
// Unstage retires the staging: an error table first (whatever still has
// the dm device open gets errors, and the krbd devices are let go), then
// every mapping is unmapped, then the device is removed (deferred while
// open). The unmapped clients are the retirement's evidence (released).

// targetState is a target staging's device-mapper state.
type targetState struct {
	// Name and UUID are the dm device's: dmName and dmUUID of the
	// attachment.
	Name string `json:"name"`
	UUID string `json:"uuid"`
	// ReadUser is the cephx user of the read-only mapping: a credential
	// issued since is only held, for the Promote.
	ReadUser string `json:"readUser,omitempty"`
	// Sectors is the table's length.
	Sectors uint64 `json:"sectors"`
	// Promoted: the table is over the read-write mapping, and the
	// read-only one is gone.
	Promoted bool `json:"promoted,omitempty"`
	// Unmapped are the clients of the mappings Promote unmapped (the
	// read-only one): part of the staging's retirement evidence.
	Unmapped []string `json:"unmapped,omitempty"`
}

// dmName and dmUUID name attachment att's dm device.
func dmName(att string) string { return "ectobase-" + att }
func dmUUID(att string) string { return "ectobase-krbd-" + att }

// isTarget reports whether req stages a read-write migration target: the
// stagings with a writer handoff.
func isTarget(req *volumepluginv1alpha1.StageRequest) bool {
	return req.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET && !req.GetReadOnly()
}

// errUnverified: a device is not what the staging expects. Nothing is
// done to it.
var errUnverified = errors.New("refusing to touch a device that is not the staging's")

// verifyMapping reads mapping id from sysfs anew and checks that it is
// spec's: its pool, namespace, image, user and read-only, and, read-write,
// that it is exclusive. A block operation on a mapping is made only after
// this check.
func (n *Plugin) verifyMapping(id int, spec mapSpec) (mapping, error) {
	ms, err := n.k.Mappings()
	if err != nil {
		return mapping{}, err
	}
	for _, m := range ms {
		if m.ID != id {
			continue
		}
		if !m.matches(spec) {
			return mapping{}, fmt.Errorf("%w: %s maps %s/%s/%s as %s, read-only %v; want %s", errUnverified, n.k.Device(id), m.Pool, m.Namespace, m.Image, m.User, m.ReadOnly, spec)
		}
		if !spec.ReadOnly && !m.Exclusive {
			return mapping{}, fmt.Errorf("%w: %s maps read-write but not exclusive", errUnverified, n.k.Device(id))
		}
		return m, nil
	}
	return mapping{}, fmt.Errorf("%w: %s is gone", errUnverified, n.k.Device(id))
}

// verifyDM returns the dm device of t, checked by its name and UUID; Exists
// is false when there is none.
func (n *Plugin) verifyDM(t *targetState) (dmInfo, error) {
	info, err := n.dm.Info(t.Name)
	if err != nil || !info.Exists {
		return info, err
	}
	if info.UUID != t.UUID {
		return dmInfo{}, fmt.Errorf("%w: device-mapper device %s has UUID %q, want %q", errUnverified, t.Name, info.UUID, t.UUID)
	}
	return info, nil
}

// targetResponse is a target staging's device: its dm node.
func (n *Plugin) targetResponse(t *targetState) *volumepluginv1alpha1.StageResponse {
	return &volumepluginv1alpha1.StageResponse{Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: n.dm.Path(t.Name)},
	}}
}

// stageTarget stages (or stages again) a read-write migration target: its
// key held, its read-only mapping, its dm device over it. A new staging is
// recorded pending first; a failure removes what it made and forgets the
// staging (forget).
func (n *Plugin) stageTarget(ctx context.Context, att string, conn rbdconn.Connection, stored *staging, bare *volumepluginv1alpha1.StageRequest, digest string, forget func() error) (*volumepluginv1alpha1.StageResponse, error) {
	if stored != nil {
		t := stored.target
		if t == nil {
			return nil, eristatus.Conflict("attachment %s is staged as a plain mapping, not as a migration target", att)
		}
		if t.Promoted {
			if err := n.checkPromoted(stored); err != nil {
				return nil, status.Errorf(codes.Unavailable, "staging %s: %v", att, err)
			}
			return n.targetResponse(t), nil
		}
		if digest != stored.keySHA256 {
			// A re-issued credential: the read-only mapping keeps the user
			// and key it has; the Promote maps with the new ones.
			n.log.Info("holding a re-issued key for the target's Promote", "attachment", att)
		}
		if err := n.ensureTarget(ctx, stored, conn); err != nil {
			return nil, targetErr(att, err)
		}
		if digest != stored.keySHA256 {
			if err := n.update(func() { stored.req, stored.keySHA256 = bare, digest }); err != nil {
				return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
			}
		}
		return n.targetResponse(t), nil
	}
	// No staging: a dm device of the attachment, or a mapping of its user,
	// is a lost state's, of an unknown key; it goes first.
	t := &targetState{Name: dmName(att), UUID: dmUUID(att)}
	if _, err := n.retire(att, &conn, t); err != nil {
		if ferr := forget(); ferr != nil {
			n.log.Warn("saving the node state after a failed Stage", "attachment", att, "error", ferr)
		}
		return nil, targetErr(att, err)
	}
	s := &staging{req: bare, keySHA256: digest, pending: true, target: t}
	if err := n.update(func() { n.stagings[att] = s }); err != nil {
		_ = forget()
		return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
	}
	if err := n.ensureTarget(ctx, s, conn); err != nil {
		if _, rerr := n.retire(att, &conn, t); rerr != nil {
			n.log.Warn("removing a failed target staging; the staging stays pending", "attachment", att, "error", rerr)
			return nil, targetErr(att, err)
		}
		if ferr := forget(); ferr != nil {
			n.log.Warn("saving the node state after a failed Stage; the staging stays pending", "attachment", att, "error", ferr)
		}
		return nil, targetErr(att, err)
	}
	n.log.Info("staged a migration target read-only", "attachment", att, "volume", bare.GetVolumeId(), "epoch", bare.GetEpoch(), "device", n.dm.Path(t.Name))
	return n.targetResponse(t), nil
}

// ensureTarget makes what a target staging s needs and is missing: conn's
// key held, the read-only mapping, the dm device with a live linear table
// over it, its node. What exists is checked, never replaced: the read-only
// mapping may be by an earlier user of the attachment.
func (n *Plugin) ensureTarget(ctx context.Context, s *staging, conn rbdconn.Connection) error {
	t := s.target
	if err := n.k.HoldKey(n.heldKey(s.req.GetAttachmentId()), conn.Key); err != nil {
		return err
	}
	ms, err := n.k.Mappings()
	if err != nil {
		return err
	}
	ro, err := n.spec(s, true)
	if err != nil {
		return err
	}
	m, ok := find(ms, ro)
	if !ok {
		ro = mapSpec{Conn: conn, User: conn.User, ReadOnly: true}
		m, ok = find(ms, ro)
	}
	if !ok {
		id, err := n.k.Map(ctx, ro)
		if err != nil {
			return err
		}
		m.ID = id
	}
	if m, err = n.verifyMapping(m.ID, ro); err != nil {
		return err
	}
	want := linearOver(m.Dev, m.Size/512)
	info, err := n.verifyDM(t)
	if err != nil {
		return err
	}
	if !info.Exists {
		if info, err = n.dm.Create(t.Name, t.UUID); err != nil {
			return err
		}
	}
	live, ok, err := n.dm.Table(t.Name, false)
	switch {
	case err != nil:
		return err
	case ok && live != want:
		return fmt.Errorf("%w: device-mapper device %s has table %q, not %q over the read-only mapping %s", errUnverified, t.Name, live, want, n.k.Device(m.ID))
	case !ok:
		if err := n.dm.Load(t.Name, want); err != nil {
			return err
		}
		if err := n.dm.Resume(t.Name); err != nil {
			return err
		}
	case info.Suspended:
		if err := n.dm.Resume(t.Name); err != nil {
			return err
		}
	}
	if info, err = n.verifyDM(t); err != nil {
		return err
	}
	if err := n.dm.MakeNode(t.Name, info.Dev); err != nil {
		return err
	}
	if err := n.share(n.dm.Path(t.Name)); err != nil {
		return err
	}
	if !s.pending && t.Sectors == want.Length && s.device == m.ID && t.ReadUser == ro.User {
		return nil
	}
	return n.update(func() { s.pending, s.device, t.Sectors, t.ReadUser = false, m.ID, want.Length, ro.User })
}

// checkPromoted verifies a promoted target staging: its dm device's live
// table is over its read-write mapping.
func (n *Plugin) checkPromoted(s *staging) error {
	rw, err := n.spec(s, false)
	if err != nil {
		return err
	}
	m, err := n.verifyMapping(s.device, rw)
	if err != nil {
		return err
	}
	if _, err := n.verifyDM(s.target); err != nil {
		return err
	}
	live, ok, err := n.dm.Table(s.target.Name, false)
	if err != nil {
		return err
	}
	if want := linearOver(m.Dev, s.target.Sectors); !ok || live != want {
		return fmt.Errorf("%w: %s's table is %q, not %q", errUnverified, s.target.Name, live, want)
	}
	return nil
}

// spec is the mapping of target staging s, read-only or read-write, without
// its key; read-write uses the newest credential's user and the held key.
func (n *Plugin) spec(s *staging, readOnly bool) (mapSpec, error) {
	conn, err := rbdconn.ParseWithoutKey(s.req.GetConnection())
	if err != nil {
		return mapSpec{}, err
	}
	spec := mapSpec{Conn: conn, User: conn.User, ReadOnly: readOnly}
	if !readOnly {
		spec.HeldKey = n.heldKey(s.req.GetAttachmentId())
	} else if s.target.ReadUser != "" {
		spec.User = s.target.ReadUser
	}
	return spec, nil
}

// promoteTarget hands a target staging's device over to a read-write,
// exclusive mapping (see the top of this file). The caller holds the
// attachment's and the volume's locks.
func (n *Plugin) promoteTarget(ctx context.Context, s *staging) error {
	t := s.target
	att := s.req.GetAttachmentId()
	if t.Promoted {
		return n.checkPromoted(s)
	}
	if s.pending {
		return fmt.Errorf("the staging of %s is pending (a Stage did not finish): stage it again first", att)
	}
	rw, err := n.spec(s, false)
	if err != nil {
		return err
	}
	ms, err := n.k.Mappings()
	if err != nil {
		return err
	}
	m, ok := find(ms, rw)
	if !ok {
		id, err := n.k.Map(ctx, rw)
		if err != nil {
			return err
		}
		m.ID = id
		n.log.Info("mapped the target read-write and exclusive", "attachment", att, "device", n.k.Device(id))
	}
	if err := faults.Hit("krbdplugin.promote.mapped"); err != nil {
		return err
	}
	if m, err = n.verifyMapping(m.ID, rw); err != nil {
		return err
	}
	if m.Size/512 < t.Sectors {
		return fmt.Errorf("%w: the read-write mapping %s has %d sectors, fewer than the staging's %d", errUnverified, n.k.Device(m.ID), m.Size/512, t.Sectors)
	}
	if err := n.swap(s, m); err != nil {
		return err
	}
	// The read-only mapping, which the dm device no longer uses.
	ro, err := n.spec(s, true)
	if err != nil {
		return err
	}
	if ms, err = n.k.Mappings(); err != nil {
		return err
	}
	for _, old := range ms {
		if !old.matches(ro) {
			continue
		}
		if _, err := n.verifyMapping(old.ID, ro); err != nil {
			return err
		}
		if err := n.k.Unmap(old.ID); err != nil {
			return fmt.Errorf("unmapping the read-only mapping %s: %w", n.k.Device(old.ID), err)
		}
		if err := n.update(func() { t.Unmapped = append(t.Unmapped, old.ClientAddr) }); err != nil {
			return err
		}
	}
	if err := faults.Hit("krbdplugin.promote.unmapped"); err != nil {
		return err
	}
	if err := n.update(func() { t.Promoted, s.device = true, m.ID }); err != nil {
		return err
	}
	if err := n.k.DropKey(rw.HeldKey); err != nil {
		n.log.Warn("dropping the promoted target's held key", "attachment", att, "error", err)
	}
	n.log.Info("promoted the migration target: its device is over the exclusive read-write mapping", "attachment", att, "device", n.dm.Path(t.Name), "mapping", n.k.Device(m.ID))
	return nil
}

// swap makes the live table of s's dm device the linear table over the
// read-write mapping rw, verified, resumed. The live table must be that
// table already, or the staging's read-only one (over a read-only mapping
// of the attachment's image): nothing else is ever swapped out. The
// inactive table is checked (and loaded) to be exactly the wanted one
// before the resume.
func (n *Plugin) swap(s *staging, rw mapping) error {
	t := s.target
	want := linearOver(rw.Dev, t.Sectors)
	info, err := n.verifyDM(t)
	if err != nil {
		return err
	}
	if !info.Exists {
		return fmt.Errorf("%w: device-mapper device %s is gone", errUnverified, t.Name)
	}
	live, ok, err := n.dm.Table(t.Name, false)
	if err != nil {
		return err
	}
	switch {
	case ok && live == want:
		// Swapped already (a crash after the resume): resume, should it
		// be suspended, with no other table to swap in.
		if info.Inactive {
			if err := n.dm.Clear(t.Name); err != nil {
				return err
			}
		}
		if info.Suspended {
			if err := n.dm.Resume(t.Name); err != nil {
				return err
			}
		}
		return n.verifyLive(t, want)
	case !ok:
		return fmt.Errorf("%w: device-mapper device %s has no live table", errUnverified, t.Name)
	}
	if err := n.isStagedTable(s, live); err != nil {
		return err
	}
	if !info.Suspended {
		if err := n.dm.Suspend(t.Name); err != nil {
			return err
		}
	}
	if err := faults.Hit("krbdplugin.promote.suspended"); err != nil {
		return err
	}
	inactive, iok, err := n.dm.Table(t.Name, true)
	if err != nil {
		return err
	}
	if !iok || inactive != want {
		if iok {
			if err := n.dm.Clear(t.Name); err != nil {
				return err
			}
		}
		if err := n.dm.Load(t.Name, want); err != nil {
			return err
		}
	}
	if err := faults.Hit("krbdplugin.promote.loaded"); err != nil {
		return err
	}
	// The table to resume onto, and its device, checked anew.
	if inactive, iok, err = n.dm.Table(t.Name, true); err != nil {
		return err
	}
	if !iok || inactive != want {
		return fmt.Errorf("%w: %s's inactive table is %q, not %q", errUnverified, t.Name, inactive, want)
	}
	rwSpec, err := n.spec(s, false)
	if err != nil {
		return err
	}
	if again, err := n.verifyMapping(rw.ID, rwSpec); err != nil {
		return err
	} else if again.Dev != rw.Dev {
		return fmt.Errorf("%w: %s's device number changed", errUnverified, n.k.Device(rw.ID))
	}
	if _, err := n.verifyDM(t); err != nil {
		return err
	}
	if err := n.dm.Resume(t.Name); err != nil {
		return err
	}
	if err := faults.Hit("krbdplugin.promote.resumed"); err != nil {
		return err
	}
	return n.verifyLive(t, want)
}

// isStagedTable checks that table is s's staged one: linear, over a
// read-only mapping of the attachment's image.
func (n *Plugin) isStagedTable(s *staging, table dmTarget) error {
	ro, err := n.spec(s, true)
	if err != nil {
		return err
	}
	ms, err := n.k.Mappings()
	if err != nil {
		return err
	}
	for _, m := range ms {
		if m.matches(ro) && linearOver(m.Dev, s.target.Sectors) == table {
			return nil
		}
	}
	return fmt.Errorf("%w: %s's live table %q is not over the attachment's read-only mapping", errUnverified, s.target.Name, table)
}

// verifyLive checks that t's dm device runs, not suspended, on table want.
func (n *Plugin) verifyLive(t *targetState, want dmTarget) error {
	info, err := n.verifyDM(t)
	if err != nil {
		return err
	}
	live, ok, err := n.dm.Table(t.Name, false)
	if err != nil {
		return err
	}
	if !info.Exists || info.Suspended || !ok || live != want {
		return fmt.Errorf("%w: %s after the swap: suspended %v, table %q, want %q", errUnverified, t.Name, info.Suspended, live, want)
	}
	return nil
}

// retire removes the dm device t (when t is set and it exists) and every
// mapping of attachment att's users of conn's image (any image, conn nil:
// a lost state's), and drops its held
// key: the dm device gets an error table first, so whatever has it open
// gets errors and its mappings are let go; then the mappings are unmapped,
// then the device removed, deferred while it is open. It returns the
// client addresses of the mappings it unmapped: the evidence that those
// clients write no more.
func (n *Plugin) retire(att string, conn *rbdconn.Connection, t *targetState) ([]string, error) {
	var info dmInfo
	if t != nil {
		var err error
		if info, err = n.verifyDM(t); err != nil {
			return nil, err
		}
	}
	if info.Exists {
		live, ok, err := n.dm.Table(t.Name, false)
		if err != nil {
			return nil, err
		}
		length := t.Sectors
		if ok {
			length = live.Length
		}
		switch {
		case ok && live.Type == "error":
			if info.Suspended {
				if err := n.dm.Resume(t.Name); err != nil {
					return nil, err
				}
			}
		case length > 0:
			if info.Inactive {
				if err := n.dm.Clear(t.Name); err != nil {
					return nil, err
				}
			}
			if err := n.dm.Load(t.Name, errorTable(length)); err != nil {
				return nil, err
			}
			if err := n.dm.Resume(t.Name); err != nil {
				return nil, err
			}
		}
		// A device with no table at all (a Stage cut short) holds no
		// mapping: it is only removed.
		if err := faults.Hit("krbdplugin.retire.errortable"); err != nil {
			return nil, err
		}
	}
	ms, err := n.k.Mappings()
	if err != nil {
		return nil, err
	}
	var unmapped []string
	for _, m := range ms {
		if !m.ofAttachment(att) {
			continue
		}
		// The attachment's users are the attachment's alone: its mapping of
		// another image is a lost state's, and goes too.
		if conn != nil && (m.Pool != conn.Pool || m.Namespace != conn.Namespace || m.Image != conn.Image) {
			n.log.Warn("unmapping a mapping of the attachment's user of another image", "attachment", att, "device", n.k.Device(m.ID), "maps", m.Pool+"/"+m.Namespace+"/"+m.Image)
		}
		if err := n.k.Unmap(m.ID); err != nil {
			return unmapped, fmt.Errorf("unmapping %s: %w", n.k.Device(m.ID), err)
		}
		unmapped = append(unmapped, m.ClientAddr)
		n.log.Info("unmapped", "attachment", att, "device", n.k.Device(m.ID), "client", m.ClientAddr, "readOnly", m.ReadOnly)
	}
	if info.Exists {
		if err := n.dm.Remove(t.Name, true); err != nil {
			return unmapped, err
		}
		if err := n.dm.RemoveNode(t.Name, info.Dev); err != nil {
			return unmapped, err
		}
	}
	if err := n.k.DropKey(n.heldKey(att)); err != nil {
		return unmapped, err
	}
	return unmapped, nil
}

// targetErr is a target staging's error as a status: a mapping refused
// for the exclusive lock or the caps (EROFS, EACCES, EPERM), or without
// its held key, is Unavailable: the backend has not handed the volume
// over yet (VolumeRuntime.Promote), and a later Promote may succeed. A
// device not what it should be is FailedPrecondition; the rest go as
// mapErr says.
func targetErr(att string, err error) error {
	switch {
	case errors.Is(err, syscall.EROFS):
		return status.Errorf(codes.Unavailable, "staging %s: another client holds the image's exclusive lock: the backend has not handed the volume over yet (VolumeRuntime.Promote): %v", att, err)
	case errors.Is(err, syscall.EACCES), errors.Is(err, syscall.EPERM):
		return status.Errorf(codes.Unavailable, "staging %s: the attachment's user may not write yet: the backend has not granted it (VolumeRuntime.Promote): %v", att, err)
	case errors.Is(err, errNoHeldKey):
		return status.Errorf(codes.FailedPrecondition, "staging %s: %v; unstage it", att, err)
	case errors.Is(err, errUnverified):
		return status.Errorf(codes.FailedPrecondition, "staging %s: %v", att, err)
	}
	return mapErr(att, err)
}
