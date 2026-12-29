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

// Every staging a guest may write is a device-mapper device,
// ectobase-<attachment>, with a linear table over the krbd mapping: the
// hypervisor opens /dev/mapper/<it>. dm can wait until every request of the
// device is answered, which krbd itself offers nobody (unstage.go), and it can
// swap the mapping under an open device, which a live migration needs:
//
// Stage of a read-write migration target maps the image read-only: no
// exclusive lock, no watch, so the source keeps both. The table over it is
// read-write, as the hypervisor opens the device so when it receives the guest,
// which writes nothing while it is paused. The target's cephx user has read-only
// caps until the backend's Promote (rbdruntime). Stage holds the target's key in
// the kernel's keyring (HoldKey) for the plugin's Promote.
//
// Promote runs while the guest is paused, so it does no more than it must: it
// maps the image read-write and exclusive with the held key, which
// takes the exclusive lock (a lock held by anyone else, or caps not yet
// upgraded, fails the map: the backend has not promoted the target, and the
// Promote answers Unavailable), records that the guest may write from now on,
// and by which client, and swaps the dm device onto the mapping: suspend (I/O
// queues), load the linear table over it, resume; the hypervisor's file
// descriptor never changes. The read-only mapping and the held key go after the
// answer (settleLater). Every
// step is checked against the kernel's state first, so a Promote again
// after a crash anywhere finishes the swap; it never resumes the device
// onto a table it did not verify to be the read-write mapping of this
// attachment's image.

// dmState is a staging's dm device.
type dmState struct {
	// Name and UUID are the dm device's: dmName and dmUUID of the
	// attachment.
	Name string `json:"name"`
	UUID string `json:"uuid"`
	// Sectors is the table's length.
	Sectors uint64 `json:"sectors"`
	// Target: a read-write migration target's.
	Target bool `json:"target,omitempty"`
	// ReadUser is the cephx user of a target's read-only mapping: a credential
	// issued since is only held, for the Promote.
	ReadUser string `json:"readUser,omitempty"`
	// Promoted: the table is over the read-write mapping.
	Promoted bool `json:"promoted,omitempty"`
}

// dmName and dmUUID name attachment att's dm device.
func dmName(att string) string { return "ectobase-" + att }
func dmUUID(att string) string { return "ectobase-krbd-" + att }

// isTarget reports whether req stages a read-write migration target.
func isTarget(req *volumepluginv1alpha1.StageRequest) bool {
	return req.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET && !req.GetReadOnly()
}

// errUnverified: a device is not what the staging expects. Nothing is
// done to it.
var errUnverified = errors.New("refusing to touch a device that is not the staging's")

// verifyMapping reads mapping id from sysfs anew and checks that it is
// spec's: its pool, namespace, image, user and read-only, the address that its
// client states, by which the provider would cut it off, and, read-write, that it is
// exclusive. A block operation on a mapping is made only after this check.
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
		if ip, err := m.clientIP(); err != nil || ip != spec.Conn.Address {
			return mapping{}, fmt.Errorf("%w: the client of %s states the address %q, want %s", errUnverified, n.k.Device(id), m.ClientAddr, spec.Conn.Address)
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
func (n *Plugin) verifyDM(t *dmState) (dmInfo, error) {
	info, err := n.dm.Info(t.Name)
	if err != nil || !info.Exists {
		return info, err
	}
	if info.UUID != t.UUID {
		return dmInfo{}, fmt.Errorf("%w: device-mapper device %s has UUID %q, want %q", errUnverified, t.Name, info.UUID, t.UUID)
	}
	return info, nil
}

// stageTarget stages (or stages again) a read-write migration target: its
// key held, its read-only mapping, its dm device over it. A new staging is
// recorded pending first; a failure removes what it made and forgets the
// staging (forget).
func (n *Plugin) stageTarget(ctx context.Context, att string, conn rbdconn.Connection, stored *staging, bare *volumepluginv1alpha1.StageRequest, digest string, forget func() error) (*volumepluginv1alpha1.StageResponse, error) {
	if stored != nil {
		if !stored.isTarget() {
			return nil, eristatus.Conflict("attachment %s is staged as a plain mapping, not as a migration target", att)
		}
		t := stored.dm
		n.mu.Lock()
		writable := n.records[att].Writable
		n.mu.Unlock()
		if t.Promoted || writable {
			// A Promote that died after its record is finished here too.
			if err := n.promoteTarget(ctx, stored, nil); err != nil {
				return nil, status.Errorf(codes.Unavailable, "staging %s: %v", att, err)
			}
			n.settleLater(att)
			return blockPath(n.dm.Path(t.Name)), nil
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
		return blockPath(n.dm.Path(t.Name)), nil
	}
	// No staging: a dm device of the attachment, or a mapping of its user,
	// is a lost state's, of an unknown key; it goes first.
	t := &dmState{Name: dmName(att), UUID: dmUUID(att), Target: true}
	if err := n.removeDevices(att, t, nil); err != nil {
		if ferr := forget(); ferr != nil {
			n.log.Warn("saving the node state after a failed Stage", "attachment", att, "error", ferr)
		}
		return nil, targetErr(att, err)
	}
	s := &staging{req: bare, keySHA256: digest, pending: true, dm: t}
	if err := n.update(func() { n.stagings[att] = s; n.recordOf(bare) }); err != nil {
		_ = forget()
		return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
	}
	if err := n.ensureTarget(ctx, s, conn); err != nil {
		n.dropFailed(att, t, forget)
		return nil, targetErr(att, err)
	}
	n.log.Info("staged a migration target read-only", "attachment", att, "volume", bare.GetVolumeId(), "epoch", bare.GetEpoch(), "device", n.dm.Path(t.Name))
	return blockPath(n.dm.Path(t.Name)), nil
}

// ensureTarget makes what a target staging s needs and is missing: conn's
// key held, the read-only mapping, the dm device with a live linear table
// over it, its node. What exists is checked, never replaced: the read-only
// mapping may be by an earlier user of the attachment.
func (n *Plugin) ensureTarget(ctx context.Context, s *staging, conn rbdconn.Connection) error {
	t, att := s.dm, s.req.GetAttachmentId()
	if err := n.k.HoldKey(n.heldKey(att), conn.Key); err != nil {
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
		id, err := n.mapFor(ctx, att, ro)
		if err != nil {
			return err
		}
		m.ID = id
	}
	if m, err = n.verifyMapping(m.ID, ro); err != nil {
		return err
	}
	want := linearOver(m.Dev, m.Size/512)
	if s.pending || t.Sectors != want.Length || s.device != m.ID || t.ReadUser != ro.User {
		if err := n.update(func() {
			s.pending, s.device, t.Sectors, t.ReadUser = false, m.ID, want.Length, ro.User
			rec := n.records[att]
			rec.Flush, rec.Drained = "", false
			rec.addClients([]mapping{m})
		}); err != nil {
			return err
		}
	}
	return n.ensureDM(t, want)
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
	return n.verifyLive(s.dm, linearOver(m.Dev, s.dm.Sectors))
}

// ensureDM makes the dm device d with the live linear table want, its node, and
// shares it. A device with another live table is not touched: errUnverified.
func (n *Plugin) ensureDM(d *dmState, want dmTarget) error {
	info, err := n.verifyDM(d)
	if err != nil {
		return err
	}
	if !info.Exists {
		if info, err = n.dm.Create(d.Name, d.UUID); err != nil {
			return err
		}
	}
	live, ok, err := n.dm.Table(d.Name, false)
	switch {
	case err != nil:
		return err
	case ok && live != want:
		return fmt.Errorf("%w: device-mapper device %s has table %q, not %q", errUnverified, d.Name, live, want)
	case !ok:
		if err := n.dm.Load(d.Name, want); err != nil {
			return err
		}
		if err := n.dm.Resume(d.Name); err != nil {
			return err
		}
	case info.Suspended:
		if err := n.dm.Resume(d.Name); err != nil {
			return err
		}
	}
	if info, err = n.verifyDM(d); err != nil {
		return err
	}
	if err := n.dm.MakeNode(d.Name, info.Dev); err != nil {
		return err
	}
	return n.share(n.dm.Path(d.Name))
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
	} else if s.dm.ReadUser != "" {
		spec.User = s.dm.ReadUser
	}
	return spec, nil
}

// promoteTarget hands a target staging's device over to a read-write,
// exclusive mapping (see the top of this file). The caller holds the
// attachment's and the volume's locks.
func (n *Plugin) promoteTarget(ctx context.Context, s *staging, st *steps) error {
	t := s.dm
	att := s.req.GetAttachmentId()
	if t.Promoted {
		err := n.checkPromoted(s)
		st.done("look")
		return err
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
	st.done("look")
	m, ok := find(ms, rw)
	if !ok {
		id, err := n.mapFor(ctx, att, rw)
		if err != nil {
			return err
		}
		m.ID = id
		st.done("map")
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
	st.done("look")
	// Before the device takes a write: that the guest may have written, and the
	// tracker's promotion.
	var perr error
	if err := n.update(func() {
		if perr = n.tracker.Promote(s.req.GetVolumeId(), s.req.GetEpoch()); perr == nil {
			rec := n.records[att]
			rec.Writable, rec.Flush, rec.Drained = true, "", false
			rec.addClients([]mapping{m})
		}
	}); perr != nil {
		return perr
	} else if err != nil {
		return err
	}
	st.done("save")
	if err := faults.Hit("krbdplugin.promote.recorded"); err != nil {
		return err
	}
	if err := n.swap(s, m, st); err != nil {
		return err
	}
	// Saved by settleLater: a Promote again finds the device as it is.
	n.mu.Lock()
	t.Promoted, s.device = true, m.ID
	n.mu.Unlock()
	st.done("look")
	n.log.Info("promoted the migration target: its device is over the exclusive read-write mapping", "attachment", att, "device", n.dm.Path(t.Name), "mapping", n.k.Device(m.ID))
	return nil
}

// settleLater finishes the Promote of attachment att, the guest running already:
// its read-only mapping and its held key go. What fails is left to the next
// Stage or Promote, or to the Unstage.
func (n *Plugin) settleLater(att string) {
	n.background.Go(func() {
		unlock, err := n.locks.lock(context.Background(), "attachment/"+att)
		if err != nil {
			return
		}
		defer unlock()
		if err := n.settle(att); err != nil {
			n.log.Warn("removing the read-only mapping of a promoted target", "attachment", att, "error", err)
		}
	})
}

func (n *Plugin) settle(att string) error {
	n.mu.Lock()
	s := n.stagings[att]
	n.mu.Unlock()
	if !s.isTarget() || !s.dm.Promoted {
		return nil // Unstaged since.
	}
	ms, err := n.mappingsOf(att)
	if err != nil {
		return err
	}
	for _, m := range ms {
		if !m.ReadOnly {
			continue
		}
		if err := n.inCall(att, func() error { return n.k.Unmap(m.ID, func() {}) }); err != nil {
			return err
		}
		n.log.Info("unmapped", "attachment", att, "device", n.k.Device(m.ID), "client", m.ClientAddr, "readOnly", true)
	}
	if err := n.k.DropKey(n.heldKey(att)); err != nil {
		return err
	}
	return n.update(func() {})
}

// swap makes the live table of s's dm device the linear table over the
// read-write mapping rw, verified, resumed. The live table must be that
// table already, or the staging's read-only one (over a read-only mapping
// of the attachment's image): nothing else is ever swapped out. The
// inactive table is checked (and loaded) to be exactly the wanted one
// before the resume.
func (n *Plugin) swap(s *staging, rw mapping, st *steps) error {
	t := s.dm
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
	st.done("look")
	if !info.Suspended {
		if err := n.dm.Suspend(t.Name, n.opts.drainTimeout); err != nil {
			return err
		}
	}
	st.done("suspend")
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
	st.done("load")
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
	st.done("look")
	if err := n.dm.Resume(t.Name); err != nil {
		return err
	}
	st.done("resume")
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
		if m.matches(ro) && linearOver(m.Dev, s.dm.Sectors) == table {
			return nil
		}
	}
	return fmt.Errorf("%w: %s's live table %q is not over the attachment's read-only mapping", errUnverified, s.dm.Name, table)
}

// verifyLive checks that t's dm device runs, not suspended, on table want.
func (n *Plugin) verifyLive(t *dmState, want dmTarget) error {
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
