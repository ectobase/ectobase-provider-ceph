// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strings"
	"sync"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/internal/grant"
	"github.com/ectobase/ectobase-provider-ceph/internal/identity"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Plugin is the VolumePlugin of one host.
type Plugin struct {
	volumepluginv1alpha1.UnimplementedVolumePluginServer

	opts Options
	log  *slog.Logger
	k    kernel
	dm   devMapper

	// locks are the attachments' and the volumes' locks (lockAttachment).
	locks keyedMutex
	// mu guards the maps and the state file.
	mu       sync.Mutex
	tracker  *subject.Tracker
	stagings map[string]*staging
	// records outlive the stagings: one for each attachment ever staged here.
	records map[string]*record
	bootID  string
	// generations is nodeState.Generations.
	generations map[string]string
	// incomplete is nodeState.Incomplete.
	incomplete bool
	// inKernel are the calls that wait in the kernel for Ceph (await).
	inKernel map[string]chan error
	// background are the calls of settleLater.
	background sync.WaitGroup
}

// staging is a live or pending staging: the request without its
// credential, the credential's digest, and the mapping's device id.
type staging struct {
	req       *volumepluginv1alpha1.StageRequest
	keySHA256 string
	pending   bool
	device    int
	// dm is the dm device over the mapping (dm.go); nil for a read-only staging.
	// device is a migration target's read-only mapping until its Promote, its
	// read-write one after.
	dm *dmState
}

// isTarget reports whether s was staged as a read-write migration target.
func (s *staging) isTarget() bool { return s != nil && s.dm != nil && s.dm.Target }

// New returns the Plugin of opts.StateDir, restoring its state and checking
// its stagings' mappings, which outlive the agent.
func New(opts Options) (*Plugin, error) {
	if err := opts.complete(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.StateDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(opts.StateDir, 0o700); err != nil {
		return nil, err
	}
	st, err := loadState(opts.StateDir)
	if err != nil {
		return nil, err
	}
	n := &Plugin{
		opts:     opts,
		log:      opts.Log,
		k:        opts.kernel,
		dm:       opts.dm,
		tracker:  subject.NewTracker(subject.NodeTier),
		stagings: map[string]*staging{},
		records:  map[string]*record{},

		generations: map[string]string{},
		inKernel:    map[string]chan error{},

		incomplete: st.Incomplete,
	}
	if n.bootID, err = opts.bootID(); err != nil {
		return nil, fmt.Errorf("reading the boot id: %w", err)
	}
	for subj, s := range st.Subjects {
		if err := n.tracker.Restore(subj, s); err != nil {
			return nil, fmt.Errorf("restoring the node state: %w", err)
		}
	}
	maps.Copy(n.records, st.Records)
	maps.Copy(n.generations, st.Generations)
	for att, s := range st.Stagings {
		req := &volumepluginv1alpha1.StageRequest{}
		if err := proto.Unmarshal(s.Request, req); err != nil {
			return nil, fmt.Errorf("restoring staging %s: %w", att, err)
		}
		n.stagings[att] = &staging{req: req, keySHA256: s.KeySHA256, pending: s.Pending, device: s.Device, dm: s.DM}
		if n.records[att] == nil {
			return nil, fmt.Errorf("restoring staging %s: it has no record", att)
		}
	}
	if st.BootID != n.bootID {
		if err := n.update(n.afterReboot); err != nil {
			return nil, err
		}
	}
	if !n.incomplete {
		// Left over, it would speak for a state that is lost later.
		if _, err := takeInit(opts.StateDir); err != nil {
			return nil, err
		}
	} else if ok, err := n.complete(); err != nil {
		return nil, err
	} else if !ok {
		n.log.Error("the plugin has no state: nothing is staged, and no release is clean, until `state init` says that this host is new (docs/operations.md)", "stateDir", opts.StateDir)
	}
	for att, rec := range n.records {
		if rec.Flush == flushStarted && !rec.Drained {
			// Its failure may have been told to the plugin that died. On record, so
			// that a reboot does not make it a crash like any other.
			if err := n.update(rec.doubt); err != nil {
				return nil, err
			}
			n.log.Warn("the plugin died while it flushed a device: writes the guest was told are done may be missing", "attachment", att, "volume", rec.VolumeID)
		}
	}
	ms, err := n.k.Mappings()
	if err != nil {
		return nil, fmt.Errorf("listing the rbd mappings: %w", err)
	}
	if _, err := n.k.ClientUsers(); err != nil {
		n.log.Warn("the kernel's ceph clients cannot be read (is debugfs mounted at /sys/kernel/debug, and libceph loaded?): releases are signed all the same, but one after a mapping that failed may need a Fence (docs/operations.md, no_client_left)", "error", err)
	}
	for att, s := range n.stagings {
		spec, err := specOf(s.req)
		if err != nil {
			return nil, fmt.Errorf("restoring staging %s: %w", att, err)
		}
		if s.dm != nil {
			info, err := n.verifyDM(s.dm)
			if err != nil {
				return nil, fmt.Errorf("restoring staging %s: %w", att, err)
			}
			n.log.Info("found a staging's device", "attachment", att, "device", n.dm.Path(s.dm.Name),
				"exists", info.Exists, "suspended", info.Suspended, "target", s.dm.Target, "promoted", s.dm.Promoted, "pending", s.pending, "ended", n.records[att].Ended)
			continue
		}
		switch m, ok := find(ms, spec); {
		case s.pending:
			n.log.Warn("a crash interrupted the staging; the next Stage adopts or makes its mapping, an Unstage removes it", "attachment", att)
		case !ok:
			n.log.Warn("the staging's mapping is gone; the next Stage maps it again", "attachment", att)
		case m.ID != s.device:
			n.log.Warn("the staging's mapping has another device id than recorded; the next Stage records it", "attachment", att, "device", m.ID)
		default:
			n.log.Info("re-adopted the mapping", "attachment", att, "device", n.k.Device(m.ID))
		}
	}
	for _, m := range ms {
		if att, ok := rbdconn.AttachmentOfUser(m.User); ok && n.stagings[att] == nil {
			n.log.Warn("a mapping without a staging is left alone until its Unstage", "device", n.k.Device(m.ID), "user", m.User)
		}
	}
	// Held keys are a migration target's until its Promote: any other is
	// a lost state's, and goes.
	held, err := n.k.HeldKeys()
	if err != nil {
		return nil, fmt.Errorf("listing the held keys: %w", err)
	}
	for _, desc := range held {
		att, ok := strings.CutPrefix(desc, n.heldKey(""))
		if !ok {
			continue // another agent's (another state directory)
		}
		if s := n.stagings[att]; s.isTarget() && !s.dm.Promoted {
			continue
		}
		if err := n.k.DropKey(desc); err != nil {
			return nil, err
		}
		n.log.Info("dropped a held key without a target staging", "attachment", att)
	}
	return n, nil
}

// Register installs the VolumePlugin and Identity services on s. The node
// tier has no fence verbs: they answer Unimplemented.
func (n *Plugin) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, n.identity())
	volumepluginv1alpha1.RegisterVolumePluginServer(s, n)
}

func (n *Plugin) identity() *identity.Server {
	return &identity.Server{
		Services:     []string{volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName},
		Capabilities: map[string]string{identity.CapabilityVolumeDrivers: rbdconn.Driver},
		Ready:        n.ready,
	}
}

// specOf is the mapping a stored staging request (without its key) asks
// for: the key is not needed to find a mapping.
func specOf(req *volumepluginv1alpha1.StageRequest) (mapSpec, error) {
	conn, err := rbdconn.ParseWithoutKey(req.GetConnection())
	if err != nil {
		return mapSpec{}, err
	}
	return mapSpec{Conn: conn, User: conn.User, ReadOnly: req.GetReadOnly()}, nil
}

// find returns the mapping of spec's image by spec's user.
func find(ms []mapping, spec mapSpec) (mapping, bool) {
	for _, m := range ms {
		if m.matches(spec) {
			return m, true
		}
	}
	return mapping{}, false
}

// ofAttachment reports whether m is by a user of attachment att: every
// credential the attachment got has its own (rbdconn.User).
func (m mapping) ofAttachment(att string) bool {
	a, ok := rbdconn.AttachmentOfUser(m.User)
	return ok && a == att
}

// mapErr is a failed mapping's status: an image with a feature the kernel
// lacks (ENXIO) is FAILED_PRECONDITION, a mapping to remove that is open
// (errBusy) CONFLICT, a key the kernel cannot use (errKeyUnsupported) and a
// device that is not the staging's (errUnverified) FAILED_PRECONDITION too,
// anything else Unavailable. A read-write
// mapping refused because another client holds the image's exclusive
// lock (EROFS: an exclusive mapping elsewhere) is CONFLICT: reported, and
// not retried here into a fight for the lock.
func mapErr(att string, err error) error {
	if errors.Is(err, syscall.EROFS) {
		return eristatus.Conflict("staging %s: another client holds the image's exclusive lock (a writer elsewhere): %v", att, err)
	}
	if errors.Is(err, errBusy) {
		return eristatus.Conflict("staging %s: %v", att, err)
	}
	if errors.Is(err, errKeyUnsupported) || errors.Is(err, errUnverified) {
		return status.Errorf(codes.FailedPrecondition, "staging %s: %v", att, err)
	}
	if errors.Is(err, syscall.ENXIO) {
		return status.Errorf(codes.FailedPrecondition, "staging %s: the kernel cannot map the image (a feature it lacks?): %v", att, err)
	}
	return status.Errorf(codes.Unavailable, "staging %s: %v", att, err)
}

// ensureMapped returns spec's mapping. One there is, is adopted: the
// attachment's staging is recorded with this Stage's key before any mapping of
// it is made, so a mapping of spec (made by a Stage that crashed before it
// recorded it) has that key. One of another image or another read-only goes
// first: errBusy while it is open.
func (n *Plugin) ensureMapped(ctx context.Context, att string, spec mapSpec) (mapping, error) {
	ms, err := n.mappingsOf(att)
	if err != nil {
		return mapping{}, err
	}
	m, ok := find(ms, spec)
	if !ok {
		if err := n.recordClients(att, ms); err != nil {
			return mapping{}, err
		}
		for _, old := range ms {
			if err := n.inCall(att, func() error { return n.k.Unmap(old.ID) }); err != nil {
				return mapping{}, fmt.Errorf("removing the attachment's mapping %s, of another image: %w", n.k.Device(old.ID), err)
			}
		}
		if m.ID, err = n.mapFor(ctx, att, spec); err != nil {
			return mapping{}, err
		}
	}
	return n.verifyMapping(m.ID, spec)
}

// stagePlain makes what the staging s, but for a migration target's, needs and is
// missing, and returns its device: the mapping itself if it is read-only, else
// the dm device over it, so that Unstage can tell when every request of the
// device is answered.
func (n *Plugin) stagePlain(ctx context.Context, att string, s *staging, spec mapSpec) (*volumepluginv1alpha1.StageResponse, error) {
	m, err := n.ensureMapped(ctx, att, spec)
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	rec := n.records[att]
	n.mu.Unlock()
	// Before the device exists, or runs again: the guest may write once it does.
	if s.pending || s.device != m.ID || rec.Drained || rec.Flush != "" {
		if err := n.update(func() {
			s.pending, s.device = false, m.ID
			rec.Flush, rec.Drained = "", false
			rec.addClients([]mapping{m})
			rec.Writable = rec.Writable || !spec.ReadOnly
			if s.dm != nil {
				s.dm.Sectors = m.Size / 512
			}
		}); err != nil {
			return nil, err
		}
	}
	if err := faults.Hit("krbdplugin.stage.mapped"); err != nil {
		return nil, err
	}
	if s.dm == nil {
		return blockPath(n.k.Device(m.ID)), n.share(n.k.Device(m.ID))
	}
	return blockPath(n.dm.Path(s.dm.Name)), n.ensureDM(s.dm, linearOver(m.Dev, s.dm.Sectors))
}

func blockPath(path string) *volumepluginv1alpha1.StageResponse {
	return &volumepluginv1alpha1.StageResponse{Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: path},
	}}
}

// share gives the device node dev to opts.DeviceGroup (0660), or keeps
// it root's (0600).
func (n *Plugin) share(dev string) error {
	if n.opts.deviceGID >= 0 {
		if err := os.Chown(dev, -1, n.opts.deviceGID); err != nil {
			return err
		}
		return os.Chmod(dev, 0o660)
	}
	return os.Chmod(dev, 0o600)
}

// Stage maps an attachment's volume, and answers its block device: a dm device
// over the mapping, or, read-only, the mapping.
//
// A new staging is persisted as pending before it is mapped, and marked
// served once the mapping exists: a crash in between leaves a staging the
// next Stage completes, adopting the mapping, and an Unstage removes.
func (n *Plugin) Stage(ctx context.Context, req *volumepluginv1alpha1.StageRequest) (*volumepluginv1alpha1.StageResponse, error) {
	att, vol := req.GetAttachmentId(), req.GetVolumeId()
	if !rbdconn.ValidID(att) || !rbdconn.ValidID(vol) {
		return nil, status.Errorf(codes.InvalidArgument, "attachment_id %q and volume_id %q must be valid ids", att, vol)
	}
	mode, err := grant.Mode(req.GetMode())
	if err != nil {
		return nil, err
	}
	if req.GetEncryption() != nil {
		return nil, eristatus.Unsupported("staging %s: encryption is not supported", att)
	}
	conn, err := rbdconn.Parse(req.GetConnection())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "staging %s: %v", att, err)
	}
	if a, ok := rbdconn.AttachmentOfUser(conn.User); !ok || a != att {
		return nil, status.Errorf(codes.InvalidArgument, "staging %s: the connection's credential is not the attachment's", att)
	}
	if _, err := monAddrs(conn.MonHost); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "staging %s: %v", att, err)
	}
	spec := mapSpec{Conn: conn, User: conn.User, ReadOnly: req.GetReadOnly()}

	unlock, err := n.lockAttachment(ctx, att, vol)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := n.needState("staging", att); err != nil {
		return nil, err
	}
	n.mu.Lock()
	stored, rec := n.stagings[att], n.records[att]
	first, used := n.generations[req.GetHost().GetGeneration()]
	n.mu.Unlock()
	if used && first != n.bootID {
		// The backend may have ended it, and cut off whatever is under it.
		return nil, eristatus.New(codes.FailedPrecondition, eristatus.ReasonStaleHostIncarnation, "staging %s: generation %s is of an earlier boot of host %s", att, req.GetHost().GetGeneration(), req.GetHost().GetName())
	}
	if stored != nil && stored.req.GetVolumeId() != vol {
		return nil, eristatus.Conflict("attachment %s already stages volume %s", att, stored.req.GetVolumeId())
	}
	if rec != nil && rec.VolumeID != vol {
		// The tracker's tombstone is per volume: the id must not come back on
		// another one.
		return nil, eristatus.Conflict("attachment %s was staged with volume %s", att, rec.VolumeID)
	}
	before, known := n.tracker.Snapshot(vol)
	if err := n.tracker.Acquire(vol, att, req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	bare, digest := withoutKey(req)

	// forget removes the staging and the tracker's admission as if the
	// Stage had never come: a failed mapping must not tombstone the
	// attachment. The volume's lock makes the snapshot current. The record
	// stays: it knows the clients there were.
	written := rec != nil && rec.Writable
	forget := func() error {
		return n.update(func() {
			delete(n.stagings, att)
			if r := n.records[att]; r != nil {
				// Nobody was given the device.
				r.Writable = written
			}
			if known {
				_ = n.tracker.Restore(vol, before)
			} else {
				n.tracker.Forget(vol)
			}
		})
	}
	if stored != nil && !sameStaging(stored.req, bare) {
		return nil, eristatus.Conflict("attachment %s is already staged with different content", att)
	}
	// A read-write migration target, staged or promoted, whatever the mode
	// it is staged again in (a promoted holder in either): dm.go.
	if isTarget(req) || stored.isTarget() {
		return n.stageTarget(ctx, att, conn, stored, bare, digest, forget)
	}
	d := &dmState{Name: dmName(att), UUID: dmUUID(att)}

	if stored != nil {
		if digest != stored.keySHA256 {
			// The same staging with another credential: the backend revoked
			// the one it had and issued a new one (an incident, say). A kernel
			// client's user and key cannot change: a mapping not in use is
			// made again with the new ones; one in use keeps its own.
			switch err := n.remake(att, stored, bare, digest); {
			case errors.Is(err, errBusy):
				return nil, eristatus.Conflict("attachment %s is staged and its device is in use; the mapping keeps the key it has", att)
			case err != nil:
				return nil, status.Errorf(codes.Unavailable, "staging %s: letting go of the device for the re-issued key: %v", att, err)
			}
			n.log.Info("mapping again with a re-issued key", "attachment", att)
		}
		resp, err := n.stagePlain(ctx, att, stored, spec)
		if err != nil {
			return nil, mapErr(att, err)
		}
		return resp, nil
	}

	// A device the attachment has without a record is of an unknown key:
	// it goes before the record does, so that a mapping beside a pending
	// record is always of the record's key, and a crash in between does
	// not leave the next Stage one of another key to adopt.
	if err := n.removeDevices(att, d); err != nil {
		if ferr := forget(); ferr != nil {
			n.log.Warn("saving the node state after a failed Stage", "attachment", att, "error", ferr)
		}
		return nil, mapErr(att, err)
	}
	s := &staging{req: bare, keySHA256: digest, pending: true}
	if !spec.ReadOnly {
		s.dm = d
	}
	if err := n.update(func() { n.stagings[att] = s; n.recordOf(req) }); err != nil {
		_ = forget()
		return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
	}
	resp, err := n.stagePlain(ctx, att, s, spec)
	if err != nil {
		n.dropFailed(att, d, forget)
		return nil, mapErr(att, err)
	}
	n.log.Info("staged", "attachment", att, "volume", vol, "epoch", req.GetEpoch(), "device", resp.GetDevice().GetBlockPath(), "mapping", n.k.Device(s.device), "readOnly", req.GetReadOnly())
	return resp, nil
}

// recordOf returns the record of the attachment that req stages, a new one if it
// has none, with the generation it is staged under, which it notes with this boot.
// The caller holds n.mu, and saves both, before anything is mapped.
func (n *Plugin) recordOf(req *volumepluginv1alpha1.StageRequest) *record {
	rec := n.records[req.GetAttachmentId()]
	if rec == nil {
		rec = &record{VolumeID: req.GetVolumeId(), Epoch: req.GetEpoch()}
		n.records[req.GetAttachmentId()] = rec
	}
	if g := req.GetHost().GetGeneration(); g != "" {
		rec.Generation, n.generations[g] = g, n.bootID
	}
	return rec
}

// dropFailed removes what a new staging's failed Stage made, and forgets the
// staging. If that fails too, it stays, and a Stage or an Unstage goes on.
func (n *Plugin) dropFailed(att string, d *dmState, forget func() error) {
	if err := n.removeDevices(att, d); err != nil {
		n.log.Warn("removing what a failed Stage made; the staging stays", "attachment", att, "error", err)
	} else if err := forget(); err != nil {
		n.log.Warn("saving the node state after a failed Stage; the staging stays", "attachment", att, "error", err)
	}
}

// remake lets go of the device of staging s, which nobody has open, for a mapping
// with the credential of bare: errBusy if somebody has.
func (n *Plugin) remake(att string, s *staging, bare *volumepluginv1alpha1.StageRequest, digest string) error {
	n.mu.Lock()
	rec := n.records[att]
	n.mu.Unlock()
	d := s.dm
	if d == nil {
		d = &dmState{Name: dmName(att), UUID: dmUUID(att)}
	}
	info, err := n.verifyDM(d)
	if err != nil {
		return err
	}
	if info.Exists && rec.Writable {
		ms, err := n.mappingsOf(att)
		if err != nil {
			return err
		}
		if err := n.drain(att, d, rec, ms, false, n.update); err != nil {
			return err
		}
	}
	if err := n.removeDevices(att, d); err != nil {
		return err
	}
	return n.update(func() { s.req, s.keySHA256, s.pending = bare, digest, true })
}

// lockAttachment locks attachment att, then volume vol, and
// returns their unlock. Attachment before volume, always: one verb holds
// one attachment. The volume's lock keeps a failed Stage's restore of the
// volume's tracker snapshot from undoing another attachment's grant.
func (n *Plugin) lockAttachment(ctx context.Context, att, vol string) (unlock func(), err error) {
	unlockAtt, err := n.locks.lock(ctx, "attachment/"+att)
	if err != nil {
		return nil, err
	}
	unlockVol, err := n.locks.lock(ctx, "volume/"+vol)
	if err != nil {
		unlockAtt()
		return nil, err
	}
	return func() { unlockVol(); unlockAtt() }, nil
}

// Promote promotes a staging: the tracker's promotion and, for a
// read-write migration target, the swap of its device onto an
// exclusive read-write mapping (dm.go), first; a plain staging's is
// bookkeeping only.
func (n *Plugin) Promote(ctx context.Context, req *volumepluginv1alpha1.PromoteRequest) (*volumepluginv1alpha1.PromoteResponse, error) {
	att := req.GetAttachmentId()
	unlock, err := n.lockAttachment(ctx, att, req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := n.needState("promoting", att); err != nil {
		return nil, err
	}
	n.mu.Lock()
	vol, epoch, err := n.holderOf(att)
	n.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if vol != req.GetVolumeId() || epoch != req.GetEpoch() {
		return nil, eristatus.Conflict("attachment %s stages volume %s at epoch %d", att, vol, epoch)
	}
	n.mu.Lock()
	s := n.stagings[att]
	n.mu.Unlock()
	if s.isTarget() {
		// The epoch rules first: a stale or fenced Promote maps nothing.
		if err := n.tracker.Use(vol, att, epoch); err != nil {
			return nil, err
		}
		if err := n.promoteTarget(ctx, s); err != nil {
			return nil, targetErr(att, err)
		}
		n.settleLater(att)
		return &volumepluginv1alpha1.PromoteResponse{}, nil
	}
	var perr error
	if err := n.update(func() { perr = n.tracker.Promote(vol, epoch) }); perr != nil {
		return nil, perr
	} else if err != nil {
		return nil, status.Errorf(codes.Internal, "promoting %s: saving the node state: %v", att, err)
	}
	return &volumepluginv1alpha1.PromoteResponse{}, nil
}

// holderOf returns the volume and epoch attachment att stages or staged.
// The caller holds n.mu.
func (n *Plugin) holderOf(att string) (string, int64, error) {
	if s := n.stagings[att]; s != nil {
		return s.req.GetVolumeId(), s.req.GetEpoch(), nil
	}
	if r := n.records[att]; r != nil {
		return r.VolumeID, r.Epoch, nil
	}
	return "", 0, status.Errorf(codes.NotFound, "attachment %s not found", att)
}

// update applies change under n.mu and writes the node state. The write is
// under n.mu too, so the file always holds the latest state.
func (n *Plugin) update(change func()) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	change()
	return n.persist()
}

// errNoState: the plugin does not know what was here before.
var errNoState = errors.New("the host's volume plugin has no state, and nobody said that the host is new (`state init`, docs/operations.md)")

// needState refuses to go on with attachment att while the plugin has no state.
func (n *Plugin) needState(doing, att string) error {
	if ok, err := n.complete(); err != nil {
		return status.Errorf(codes.Unavailable, "%s %s: %v", doing, att, err)
	} else if !ok {
		return status.Errorf(codes.FailedPrecondition, "%s %s: %v", doing, att, errNoState)
	}
	return nil
}

// ready is what Identity's Probe asks: without a state nothing can be staged.
func (n *Plugin) ready(context.Context) error {
	if ok, err := n.complete(); err != nil {
		return err
	} else if !ok {
		return errNoState
	}
	return nil
}

// complete reports whether the state knows every attachment this host ever
// staged. An incomplete one is complete once InitState's word is there. The word
// is used up first: a crash in between costs the word, and nothing else.
func (n *Plugin) complete() (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.incomplete {
		return true, nil
	}
	if ok, err := takeInit(n.opts.StateDir); err != nil || !ok {
		return false, err
	}
	n.incomplete = false
	if err := n.persist(); err != nil {
		n.incomplete = true
		return false, err
	}
	n.log.Warn("this host is new to the plugin, by the word of `state init`")
	return true, nil
}

// persist writes the node state. The caller holds n.mu.
func (n *Plugin) persist() error {
	st := &nodeState{
		Version:  stateVersion,
		BootID:   n.bootID,
		Subjects: map[string]subject.SubjectState{},
		Stagings: map[string]stagingState{},
		Records:  n.records,

		Generations: n.generations,

		Incomplete: n.incomplete,
	}
	for _, subj := range n.tracker.SubjectIDs() {
		if s, ok := n.tracker.Snapshot(subj); ok {
			st.Subjects[subj] = s
		}
	}
	for att, s := range n.stagings {
		b, err := proto.MarshalOptions{Deterministic: true}.Marshal(s.req)
		if err != nil {
			return err
		}
		st.Stagings[att] = stagingState{Request: b, KeySHA256: s.keySHA256, Pending: s.pending, Device: s.device, DM: s.dm}
	}
	return saveState(n.opts.StateDir, st)
}

// sameStaging reports whether two stagings of an attachment ask for the
// same, whatever credential they carry: the backend may issue another.
func sameStaging(a, b *volumepluginv1alpha1.StageRequest) bool {
	a, b = proto.CloneOf(a), proto.CloneOf(b)
	for _, r := range []*volumepluginv1alpha1.StageRequest{a, b} {
		if r.GetConnection() != nil {
			r.Connection.Credential = nil
		}
	}
	return grant.Same(a, b)
}

// withoutKey returns a copy of req whose connection's credential has only
// its user's name, and the whole credential's hex SHA-256.
func withoutKey(req *volumepluginv1alpha1.StageRequest) (*volumepluginv1alpha1.StageRequest, string) {
	bare := proto.CloneOf(req)
	sum := sha256.Sum256(bare.GetConnection().GetCredential())
	if bare.GetConnection() != nil {
		bare.Connection.Credential = rbdconn.WithoutKey(bare.GetConnection().GetCredential())
	}
	return bare, hex.EncodeToString(sum[:])
}

// heldKey is the description of attachment att's held key (keyring.go):
// scoped by the state directory, so agents of separate state directories on
// one kernel (the tests' hosts) keep apart.
func (n *Plugin) heldKey(att string) string {
	sum := sha256.Sum256([]byte(n.opts.StateDir))
	return heldKeyPrefix + hex.EncodeToString(sum[:4]) + ":" + att
}
