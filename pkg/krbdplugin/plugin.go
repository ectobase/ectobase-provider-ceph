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
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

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
	released map[string]released
}

// staging is a live or pending staging: the request without its
// credential, the credential's digest, and the mapping's device id.
type staging struct {
	req       *volumepluginv1alpha1.StageRequest
	keySHA256 string
	pending   bool
	device    int
	// target is a read-write migration target's dm staging (target.go);
	// device is then its read-only mapping's id until it is promoted,
	// its read-write one's after.
	target *targetState
}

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
		released: map[string]released{},
	}
	for subj, s := range st.Subjects {
		if err := n.tracker.Restore(subj, s); err != nil {
			return nil, fmt.Errorf("restoring the node state: %w", err)
		}
	}
	for att, r := range st.Released {
		n.released[att] = r
	}
	for att, s := range st.Stagings {
		req := &volumepluginv1alpha1.StageRequest{}
		if err := proto.Unmarshal(s.Request, req); err != nil {
			return nil, fmt.Errorf("restoring staging %s: %w", att, err)
		}
		n.stagings[att] = &staging{req: req, keySHA256: s.KeySHA256, pending: s.Pending, device: s.Device, target: s.Target}
	}
	ms, err := n.k.Mappings()
	if err != nil {
		return nil, fmt.Errorf("listing the rbd mappings: %w", err)
	}
	for att, s := range n.stagings {
		spec, err := specOf(s.req)
		if err != nil {
			return nil, fmt.Errorf("restoring staging %s: %w", att, err)
		}
		if s.target != nil {
			// A Promote again finishes a handoff a crash interrupted; an
			// Unstage retires the staging (target.go).
			info, err := n.verifyDM(s.target)
			if err != nil {
				return nil, fmt.Errorf("restoring staging %s: %w", att, err)
			}
			n.log.Info("re-adopted a migration target's staging", "attachment", att, "device", n.dm.Path(s.target.Name),
				"exists", info.Exists, "suspended", info.Suspended, "promoted", s.target.Promoted, "pending", s.pending)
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
		if s := n.stagings[att]; s != nil && s.target != nil && !s.target.Promoted {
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

// findUser returns attachment att's mapping, of whatever image and user.
func (n *Plugin) findUser(att string) (mapping, bool, error) {
	ms, err := n.k.Mappings()
	if err != nil {
		return mapping{}, false, err
	}
	for _, m := range ms {
		if m.ofAttachment(att) {
			return m, true, nil
		}
	}
	return mapping{}, false, nil
}

func (n *Plugin) response(id int) *volumepluginv1alpha1.StageResponse {
	return &volumepluginv1alpha1.StageResponse{Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: n.k.Device(id)},
	}}
}

// mapErr is a failed mapping's status: an image with a feature the kernel
// lacks (ENXIO) is FAILED_PRECONDITION, a mapping to remove that is open
// (errBusy) CONFLICT, a key the kernel cannot use (errKeyUnsupported)
// FAILED_PRECONDITION too, anything else Unavailable. A read-write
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
	if errors.Is(err, errKeyUnsupported) {
		return status.Errorf(codes.FailedPrecondition, "staging %s: %v", att, err)
	}
	if errors.Is(err, syscall.ENXIO) {
		return status.Errorf(codes.FailedPrecondition, "staging %s: the kernel cannot map the image (a feature it lacks?): %v", att, err)
	}
	return status.Errorf(codes.Unavailable, "staging %s: %v", att, err)
}

// ensureMapped returns the device id of spec's mapping, shared (share).
//
// adopt: the attachment's staging was recorded with this Stage's key
// before any mapping of it was made, so a mapping of spec (made by a Stage
// that crashed before it recorded it) has that key, and is adopted.
// Otherwise, and for a mapping of another image or another read-only, a
// mapping of the attachment's user (its key unknown) is removed and made
// again: errBusy while it is open.
func (n *Plugin) ensureMapped(ctx context.Context, att string, spec mapSpec, adopt bool) (int, error) {
	if adopt {
		ms, err := n.k.Mappings()
		if err != nil {
			return 0, err
		}
		if m, ok := find(ms, spec); ok {
			if err := n.share(n.k.Device(m.ID)); err != nil {
				return 0, err
			}
			return m.ID, nil
		}
	}
	// One mapping per attachment: any other goes first.
	if err := n.unmapUser(att); err != nil {
		return 0, err
	}
	id, err := n.k.Map(ctx, spec)
	if err != nil {
		return 0, err
	}
	if err := n.share(n.k.Device(id)); err != nil {
		_ = n.k.Unmap(id)
		return 0, err
	}
	return id, nil
}

// unmapUser removes attachment att's mapping, if there is one: of an
// unknown key or another image. An open one is errBusy.
func (n *Plugin) unmapUser(att string) error {
	m, ok, err := n.findUser(att)
	if err != nil || !ok {
		return err
	}
	if err := n.k.Unmap(m.ID); err != nil {
		return fmt.Errorf("removing the attachment's mapping %s, of an unknown key or another image: %w", n.k.Device(m.ID), err)
	}
	n.log.Info("removed the attachment's mapping, of an unknown key or another image", "attachment", att, "device", n.k.Device(m.ID))
	return nil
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

// Stage maps an attachment's volume as a krbd block device.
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

	defer n.lockAttachment(att, vol)()
	n.mu.Lock()
	stored := n.stagings[att]
	r, wasReleased := n.released[att]
	n.mu.Unlock()
	if stored != nil && stored.req.GetVolumeId() != vol {
		return nil, eristatus.Conflict("attachment %s already stages volume %s", att, stored.req.GetVolumeId())
	}
	if stored == nil && wasReleased && r.VolumeID != vol {
		// The tracker's tombstone is per volume: the released id must not
		// come back on another one.
		return nil, eristatus.Conflict("attachment %s was unstaged from volume %s and can't be staged again", att, r.VolumeID)
	}
	before, known := n.tracker.Snapshot(vol)
	if err := n.tracker.Acquire(vol, att, req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	bare, digest := withoutKey(req)

	// forget removes the staging and the tracker's admission as if the
	// Stage had never come: a failed mapping must not tombstone the
	// attachment. The volume's lock makes the snapshot current.
	forget := func() error {
		return n.update(func() {
			delete(n.stagings, att)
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
	// it is staged again in (a promoted holder in either): target.go.
	if isTarget(req) || (stored != nil && stored.target != nil) {
		return n.stageTarget(ctx, att, conn, stored, bare, digest, forget)
	}

	if stored != nil {
		if digest != stored.keySHA256 {
			// The same staging with another credential: the backend revoked
			// the one it had and issued a new one (a newer host binding, or
			// the same after a Fence and Unfence or an incident). A kernel
			// client's user and key cannot change: a mapping not in use is
			// made again with the new ones; one in use keeps its own.
			if m, ok, err := n.findUser(att); err != nil {
				return nil, status.Errorf(codes.Unavailable, "staging %s: %v", att, err)
			} else if ok {
				if err := n.k.Unmap(m.ID); errors.Is(err, errBusy) {
					return nil, eristatus.Conflict("attachment %s is staged and its device %s is in use; the mapping keeps the key it has", att, n.k.Device(m.ID))
				} else if err != nil {
					return nil, status.Errorf(codes.Unavailable, "staging %s: unmapping for the re-issued key: %v", att, err)
				}
			}
			if err := n.update(func() { stored.req, stored.keySHA256, stored.pending = bare, digest, true }); err != nil {
				return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
			}
			n.log.Info("mapping again with a re-issued key", "attachment", att)
		}
		id, err := n.ensureMapped(ctx, att, spec, true)
		if err != nil {
			return nil, mapErr(att, err)
		}
		if stored.pending || stored.device != id {
			if err := n.update(func() { stored.pending, stored.device = false, id }); err != nil {
				return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
			}
		}
		return n.response(id), nil
	}

	// A mapping the attachment has without a record is of an unknown key:
	// it goes before the record does, so that a mapping beside a pending
	// record is always of the record's key, and a crash in between does
	// not leave the next Stage one of another key to adopt.
	if err := n.unmapUser(att); err != nil {
		if ferr := forget(); ferr != nil {
			n.log.Warn("saving the node state after a failed Stage", "attachment", att, "error", ferr)
		}
		return nil, mapErr(att, err)
	}
	s := &staging{req: bare, keySHA256: digest, pending: true}
	if err := n.update(func() { n.stagings[att] = s }); err != nil {
		_ = forget()
		return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
	}
	id, err := n.ensureMapped(ctx, att, spec, false)
	if err != nil {
		if ferr := forget(); ferr != nil {
			n.log.Warn("saving the node state after a failed Stage; the staging stays pending", "attachment", att, "error", ferr)
		}
		return nil, mapErr(att, err)
	}
	if err := n.update(func() { s.pending, s.device = false, id }); err != nil {
		_ = n.k.Unmap(id)
		if ferr := forget(); ferr != nil {
			n.log.Warn("saving the node state after a failed Stage; the staging stays pending", "attachment", att, "error", ferr)
		}
		return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
	}
	n.log.Info("staged", "attachment", att, "volume", vol, "epoch", req.GetEpoch(), "device", n.k.Device(id), "readOnly", req.GetReadOnly())
	return n.response(id), nil
}

// lockAttachment locks attachment att, then volume vol (when set), and
// returns their unlock. Attachment before volume, always: one verb holds
// one attachment. The volume's lock keeps a failed Stage's restore of the
// volume's tracker snapshot from undoing another attachment's grant.
func (n *Plugin) lockAttachment(att, vol string) (unlock func()) {
	unlockAtt := n.locks.lock("attachment/" + att)
	if vol == "" {
		return unlockAtt
	}
	unlockVol := n.locks.lock("volume/" + vol)
	return func() { unlockVol(); unlockAtt() }
}

// Unstage unmaps a staging. Like every cleanup verb it succeeds for
// unknown attachments; a mapping of the attachment's user without a
// staging (a lost state's) is unmapped all the same. A device still open
// is Unavailable: the caller retries once the hypervisor let it go.
func (n *Plugin) Unstage(_ context.Context, req *volumepluginv1alpha1.UnstageRequest) (*volumepluginv1alpha1.UnstageResponse, error) {
	att := req.GetAttachmentId()
	if !rbdconn.ValidID(att) {
		return nil, status.Errorf(codes.InvalidArgument, "attachment_id %q is not a valid id", att)
	}
	unlockAtt := n.locks.lock("attachment/" + att)
	defer unlockAtt()
	n.mu.Lock()
	stored := n.stagings[att]
	n.mu.Unlock()
	vol := req.GetVolumeId()
	if stored != nil {
		vol = stored.req.GetVolumeId()
	}
	if vol != "" {
		defer n.locks.lock("volume/" + vol)()
	}
	// The staging's mappings, of its image, and its dm device; with no
	// staging (a lost state's), whatever the attachment's user maps.
	var conn *rbdconn.Connection
	t := &targetState{Name: dmName(att), UUID: dmUUID(att)}
	if stored != nil {
		c, err := rbdconn.ParseWithoutKey(stored.req.GetConnection())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "unstaging %s: %v", att, err)
		}
		conn = &c
		if stored.target != nil {
			t = stored.target
		}
	}
	unmapped, err := n.retire(att, conn, t)
	if errors.Is(err, errBusy) {
		return nil, status.Errorf(codes.Unavailable, "unstaging %s: its device is still open: %v", att, err)
	} else if errors.Is(err, errUnverified) {
		return nil, status.Errorf(codes.FailedPrecondition, "unstaging %s: %v", att, err)
	} else if err != nil {
		return nil, status.Errorf(codes.Unavailable, "unstaging %s: %v", att, err)
	}
	// A promoted target's read-only client went at its Promote.
	unmapped = append(slices.Clone(t.Unmapped), unmapped...)
	now := time.Now().UTC()
	if len(unmapped) > 0 {
		// The retirement's evidence (design §4.24): these clients write
		// no more. An operator releases their fence obligations on it.
		n.log.Info("retired the staging: its kernel clients are unmapped", "attachment", att, "volume", vol, "clients", unmapped)
	}
	err = n.update(func() {
		if stored != nil {
			delete(n.stagings, att)
			n.released[att] = released{VolumeID: vol, Epoch: stored.req.GetEpoch(), Unmapped: unmapped, At: &now}
		}
		if vol != "" {
			n.tracker.Release(vol, att)
		}
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "unstaging %s: saving the node state: %v", att, err)
	}
	return &volumepluginv1alpha1.UnstageResponse{}, nil
}

// Promote promotes a staging: the tracker's promotion and, for a
// read-write migration target, the handoff of its device onto an
// exclusive read-write mapping (target.go), first; a plain staging's is
// bookkeeping only.
func (n *Plugin) Promote(ctx context.Context, req *volumepluginv1alpha1.PromoteRequest) (*volumepluginv1alpha1.PromoteResponse, error) {
	att := req.GetAttachmentId()
	defer n.lockAttachment(att, req.GetVolumeId())()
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
	if s != nil && s.target != nil {
		// The epoch rules first: a stale or fenced Promote maps nothing.
		if err := n.tracker.Use(vol, att, epoch); err != nil {
			return nil, err
		}
		if err := n.promoteTarget(ctx, s); err != nil {
			return nil, targetErr(att, err)
		}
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
	if r, ok := n.released[att]; ok {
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

// persist writes the node state. The caller holds n.mu.
func (n *Plugin) persist() error {
	st := &nodeState{
		Version:  stateVersion,
		Subjects: map[string]subject.SubjectState{},
		Stagings: map[string]stagingState{},
		Released: n.released,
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
		st.Stagings[att] = stagingState{Request: b, KeySHA256: s.keySHA256, Pending: s.pending, Device: s.device, Target: s.target}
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

// Retirement is the evidence an Unstage recorded of a staging's
// retirement (design §4.24, source retire): the kernel clients it
// unmapped, their addresses as the OSD blocklist names them, and when.
type Retirement struct {
	VolumeID string
	Epoch    int64
	Unmapped []string
	At       time.Time
}

// Retired returns attachment att's retirement evidence; false when no
// Unstage of it here recorded any (a release on evidence names it:
// ReleaseFence with EvidenceUnmapped).
func (n *Plugin) Retired(att string) (Retirement, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	r, ok := n.released[att]
	if !ok || r.At == nil {
		return Retirement{}, false
	}
	return Retirement{VolumeID: r.VolumeID, Epoch: r.Epoch, Unmapped: slices.Clone(r.Unmapped), At: *r.At}, true
}
