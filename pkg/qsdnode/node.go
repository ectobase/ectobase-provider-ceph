// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/grant"
	"github.com/ectobase/ectobase-provider-ceph/internal/identity"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Node is the VolumeNode of one host.
type Node struct {
	volumenodev1alpha1.UnimplementedVolumeNodeServer

	opts Options
	log  *slog.Logger
	// exe is exeName(opts.QemuStorageDaemon), for adoption.
	exe string

	// locks are the attachments' and the volumes' locks (lockAttachment).
	locks keyedMutex
	// mu guards the maps and the state file.
	mu       sync.Mutex
	tracker  *subject.Tracker
	stagings map[string]*staging
	released map[string]released
	daemons  map[string]*daemon
}

// staging is a live or pending staging (stagingState): the request without
// its credential, and the credential's digest.
type staging struct {
	req       *volumenodev1alpha1.StageRequest
	keySHA256 string
	pending   bool
}

// New returns the Node of opts.StateDir, restoring its state and
// re-adopting its running daemons. The daemons outlive the Node.
func New(opts Options) (*Node, error) {
	if err := opts.complete(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(opts.StateDir, stagingsDir), 0o700); err != nil {
		return nil, err
	}
	// The daemons' command lines name their sockets by the canonical path:
	// another spelling of the state directory must still adopt them.
	canonical, err := filepath.EvalSymlinks(opts.StateDir)
	if err != nil {
		return nil, err
	}
	opts.StateDir = canonical
	// Whatever mode the directories had: 0700, or 0710 with a socket group.
	for _, dir := range []string{opts.StateDir, filepath.Join(opts.StateDir, stagingsDir)} {
		if err := opts.share(dir, opts.dirMode()); err != nil {
			return nil, err
		}
	}
	st, err := loadState(opts.StateDir)
	if err != nil {
		return nil, err
	}
	n := &Node{
		opts:     opts,
		log:      opts.Log,
		exe:      exeName(opts.QemuStorageDaemon),
		tracker:  subject.NewTracker(subject.NodeTier),
		stagings: map[string]*staging{},
		released: map[string]released{},
		daemons:  map[string]*daemon{},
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
		req := &volumenodev1alpha1.StageRequest{}
		if err := proto.Unmarshal(s.Request, req); err != nil {
			return nil, fmt.Errorf("restoring staging %s: %w", att, err)
		}
		n.stagings[att] = &staging{req: req, keySHA256: s.KeySHA256, pending: s.Pending}
		if s.Pending {
			n.log.Warn("a crash interrupted the staging; the next Stage restarts it, an Unstage removes it", "attachment", att)
			continue
		}
		if d, ok := findDaemon(n.dir(att), n.exe); ok {
			n.daemons[att] = d
			n.log.Info("re-adopted qemu-storage-daemon", "attachment", att, "pid", d.pid)
		} else {
			n.log.Warn("the staging's qemu-storage-daemon is not running; the next Stage restarts it", "attachment", att)
		}
	}
	entries, err := os.ReadDir(filepath.Join(opts.StateDir, stagingsDir))
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() && n.stagings[e.Name()] == nil {
			n.log.Warn("a staging directory without a staging is left alone until its Unstage", "dir", filepath.Join(opts.StateDir, stagingsDir, e.Name()))
		}
	}
	return n, nil
}

// Register installs the VolumeNode and Identity services on s. The node
// tier has no fence verbs: they answer Unimplemented.
func (n *Node) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, n.identity())
	volumenodev1alpha1.RegisterVolumeNodeServer(s, n)
}

func (n *Node) identity() *identity.Server {
	return &identity.Server{
		Services:     []string{volumenodev1alpha1.VolumeNode_ServiceDesc.ServiceName},
		Capabilities: map[string]string{identity.CapabilityVolumeDrivers: rbdconn.Driver},
	}
}

func (n *Node) dir(att string) string    { return filepath.Join(n.opts.StateDir, stagingsDir, att) }
func (n *Node) socket(att string) string { return filepath.Join(n.dir(att), socketFile) }

func (n *Node) response(att string) *volumenodev1alpha1.StageResponse {
	return &volumenodev1alpha1.StageResponse{Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_VhostUserBlkSocket{VhostUserBlkSocket: n.socket(att)},
	}}
}

// Stage plumbs an attachment's volume as a vhost-user-blk socket.
//
// A new staging is persisted as pending before its daemon starts, and
// marked served once the daemon serves its socket: a crash in between
// leaves a staging the next Stage restarts and an Unstage removes, never an
// untracked daemon and keyring.
func (n *Node) Stage(ctx context.Context, req *volumenodev1alpha1.StageRequest) (*volumenodev1alpha1.StageResponse, error) {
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
	if sock := n.socket(att); len(sock) > maxSocketPath {
		return nil, status.Errorf(codes.InvalidArgument, "the socket path %s is longer than %d bytes: use a shorter state directory", sock, maxSocketPath)
	}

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
	if stored == nil && req.GetReadOnly() {
		// qemu's rbd driver always opens images read-write (Decision 8).
		return nil, eristatus.Unsupported("staging %s: read-only staging is not supported", att)
	}
	before, known := n.tracker.Snapshot(vol)
	if err := n.tracker.Acquire(vol, att, req.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if stored != nil {
		bare, digest := withoutKey(req)
		if !grant.Same(stored.req, bare) {
			return nil, eristatus.Conflict("attachment %s is already staged with different content", att)
		}
		if digest != stored.keySHA256 {
			// The same staging with another key: the backend re-issued it
			// (a re-Publish after Fence and Unfence makes a new user). The
			// old key is dead, and so, likely, the daemon: restart it with
			// the new one.
			if d := n.daemon(att); d != nil && d.alive() {
				// The running daemon is replaced only by one whose key
				// works: a key that does not keeps the old daemon.
				if err := probe(ctx, &n.opts, n.dir(att), att, conn, n.opts.StartTimeout); err != nil {
					return nil, eristatus.Conflict("attachment %s is staged, and its new key does not open its volume; the daemon keeps the key it has: %v", att, err)
				}
			}
			if err := n.update(func() { stored.keySHA256, stored.pending = digest, true }); err != nil {
				return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
			}
			n.log.Info("restarting qemu-storage-daemon with a re-issued key", "attachment", att)
			if err := n.start(ctx, att, conn); err != nil {
				return nil, status.Errorf(codes.Unavailable, "staging %s: %v", att, err)
			}
		}
		if err := n.ensureRunning(ctx, att, conn); err != nil {
			return nil, status.Errorf(codes.Unavailable, "staging %s: %v", att, err)
		}
		if stored.pending {
			if err := n.update(func() { stored.pending = false }); err != nil {
				return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
			}
		}
		return n.response(att), nil
	}

	// forget removes the staging and the tracker's admission as if the
	// Stage had never come: a failed start must not tombstone the
	// attachment (Decision 20). The volume's lock makes the snapshot
	// current.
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
	undo := func() {
		_ = n.stopAndRemove(context.Background(), att)
		if err := forget(); err != nil {
			n.log.Warn("saving the node state after a failed Stage; the staging stays pending", "attachment", att, "error", err)
		}
	}
	bare, digest := withoutKey(req)
	s := &staging{req: bare, keySHA256: digest, pending: true}
	if err := n.update(func() { n.stagings[att] = s }); err != nil {
		_ = forget()
		return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
	}
	if err := n.start(ctx, att, conn); err != nil {
		undo()
		return nil, status.Errorf(codes.Unavailable, "staging %s: %v", att, err)
	}
	if err := n.update(func() { s.pending = false }); err != nil {
		undo()
		return nil, status.Errorf(codes.Internal, "staging %s: saving the node state: %v", att, err)
	}
	n.log.Info("staged", "attachment", att, "volume", vol, "epoch", req.GetEpoch(), "pid", n.daemon(att).pid)
	return n.response(att), nil
}

// lockAttachment locks attachment att, then volume vol (when set), and
// returns their unlock. A verb holds them across its daemon's start or
// stop, so the slow work of one attachment blocks only its own and its
// volume's verbs; n.mu guards the maps and the state file only briefly.
// The volume's lock keeps a failed Stage's restore of the volume's tracker
// snapshot from undoing another attachment's grant. Attachment before
// volume, always: one verb holds one attachment.
func (n *Node) lockAttachment(att, vol string) (unlock func()) {
	unlockAtt := n.locks.lock("attachment/" + att)
	if vol == "" {
		return unlockAtt
	}
	unlockVol := n.locks.lock("volume/" + vol)
	return func() { unlockVol(); unlockAtt() }
}

// start stops whatever daemon still serves the staging's socket (a pending
// staging's, a lost state's), writes the staging's files and starts its
// daemon.
func (n *Node) start(ctx context.Context, att string, conn rbdconn.Connection) error {
	if err := n.stopAndRemove(ctx, att); err != nil {
		return err
	}
	dir := n.dir(att)
	if err := writeFiles(&n.opts, dir, att, conn); err != nil {
		return err
	}
	share := func(sock string) error { return n.opts.share(sock, n.opts.socketMode()) }
	d, err := startDaemon(ctx, n.opts.QemuStorageDaemon, dir, daemonArgs(dir, att, conn), n.opts.StartTimeout, share)
	if err != nil {
		return err
	}
	n.setDaemon(att, d)
	return nil
}

// ensureRunning restarts a staging's daemon that is not running. A pending
// staging has none: New does not adopt its daemon, which may not serve.
func (n *Node) ensureRunning(ctx context.Context, att string, conn rbdconn.Connection) error {
	if d := n.daemon(att); d != nil && d.alive() {
		return nil
	}
	n.log.Info("restarting qemu-storage-daemon", "attachment", att)
	return n.start(ctx, att, conn)
}

func (n *Node) daemon(att string) *daemon {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.daemons[att]
}

func (n *Node) setDaemon(att string, d *daemon) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if d == nil {
		delete(n.daemons, att)
	} else {
		n.daemons[att] = d
	}
}

// maxStrays bounds how many daemons stopAndRemove stops for one socket.
const maxStrays = 8

// stopAndRemove stops every daemon serving a staging's socket, within
// ctx's deadline: the one this node tracks, and any other the pidfile or a
// scan of /proc finds. Then it removes the staging's directory, with its
// keyring. The caller holds the attachment's lock.
func (n *Node) stopAndRemove(ctx context.Context, att string) error {
	dir := n.dir(att)
	if d := n.daemon(att); d != nil {
		if err := d.stopCtx(ctx, n.opts.StopTimeout); err != nil {
			return err
		}
		n.setDaemon(att, nil)
	}
	for range maxStrays {
		d, ok := findDaemon(dir, n.exe)
		if !ok {
			return os.RemoveAll(dir)
		}
		if err := d.stopCtx(ctx, n.opts.StopTimeout); err != nil {
			return err
		}
	}
	return fmt.Errorf("more than %d daemons serve %s", maxStrays, n.socket(att))
}

// Unstage removes a staging. Like every cleanup verb it succeeds for
// unknown attachments; a daemon still serving the attachment's socket (a
// lost state's) is stopped and its keyring removed all the same.
func (n *Node) Unstage(ctx context.Context, req *volumenodev1alpha1.UnstageRequest) (*volumenodev1alpha1.UnstageResponse, error) {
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
	if _, err := os.Lstat(n.dir(att)); stored != nil || err == nil {
		if err := n.stopAndRemove(ctx, att); err != nil {
			return nil, status.Errorf(codes.Unavailable, "unstaging %s: %v", att, err)
		}
	}
	err := n.update(func() {
		if stored != nil {
			delete(n.stagings, att)
			n.released[att] = released{VolumeID: vol, Epoch: stored.req.GetEpoch()}
		}
		if vol != "" {
			n.tracker.Release(vol, att)
		}
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "unstaging %s: saving the node state: %v", att, err)
	}
	return &volumenodev1alpha1.UnstageResponse{}, nil
}

// Promote is node-local bookkeeping: the tracker's promotion.
func (n *Node) Promote(_ context.Context, req *volumenodev1alpha1.PromoteRequest) (*volumenodev1alpha1.PromoteResponse, error) {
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
	var perr error
	if err := n.update(func() { perr = n.tracker.Promote(vol, epoch) }); perr != nil {
		return nil, perr
	} else if err != nil {
		return nil, status.Errorf(codes.Internal, "promoting %s: saving the node state: %v", att, err)
	}
	return &volumenodev1alpha1.PromoteResponse{}, nil
}

// holderOf returns the volume and epoch attachment att stages or staged.
// The caller holds n.mu.
func (n *Node) holderOf(att string) (string, int64, error) {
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
func (n *Node) update(change func()) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	change()
	return n.persist()
}

// persist writes the node state. The caller holds n.mu.
func (n *Node) persist() error {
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
		st.Stagings[att] = stagingState{Request: b, KeySHA256: s.keySHA256, Pending: s.pending}
	}
	return saveState(n.opts.StateDir, st)
}

// withoutKey returns a copy of req without the connection's credential,
// and the credential's hex SHA-256.
func withoutKey(req *volumenodev1alpha1.StageRequest) (*volumenodev1alpha1.StageRequest, string) {
	bare := proto.CloneOf(req)
	sum := sha256.Sum256(bare.GetConnection().GetCredential())
	if bare.GetConnection() != nil {
		bare.Connection.Credential = nil
	}
	return bare, hex.EncodeToString(sum[:])
}
