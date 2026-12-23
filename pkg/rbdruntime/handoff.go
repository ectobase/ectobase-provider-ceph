// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ceph/go-ceph/rados"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// The writer handoff of a live migration (design §4.24): at most one
// holder has effective write authority on a volume at any instant, and a
// previous holder never regains it.
//
// A read-write MIGRATION_TARGET attachment is authorized with read-only
// caps (AuthorizeHost): its node maps the image read-only, which takes no
// exclusive lock and registers no watch, while the source keeps its
// exclusive mapping (krbdplugin). Promote of the target moves the writer
// authority, each step idempotent and persisted before the next, so a
// Promote again after a crash or a lost answer goes on from where the
// last stopped:
//
//  1. the intent: the target, its epoch, the old attachments (every other
//     one published below the target's epoch and not released), in the
//     volume's record;
//  2. the old writer's exclusion: every client instance of the old
//     attachments (their users' monitor sessions, the clients recorded for
//     them (attachment.Clients), and the watchers and lock owners those
//     name) is blocklisted, per instance, as a fence obligation until
//     2106, and read back from the OSD blocklist (establish). A lock owner no old attachment's session names fails
//     the Promote here, before any credential is revoked: it may be a
//     writer the handoff cannot exclude, and a later Promote can still
//     attribute it;
//  3. the old attachments' credentials revoked (revokeUser: their
//     sessions blocklisted again, their users deleted);
//  4. the image's exclusive lock broken, only when its owner is a client
//     instance step 2 blocklisted and verified; a lock owned by anyone
//     else fails the Promote;
//  5. the target's caps upgraded to read-write, under the fence
//     integrity check of every grant (admission.go), with the tracker's
//     promotion and the handoff done, saved together.
//
// Then the target's node maps the image read-write and exclusive, and
// swaps its device onto that mapping (VolumePlugin.Promote). The old
// attachments' fence obligations stand until an operator releases them on
// evidence: the source's retirement (its Unstage unmaps its clients; the
// plugin records and logs them), with EvidenceUnmapped.
//
// Steps 2 to 4 are the storage handoff's irreversible milestone: once a
// client instance of the source is blocklisted, the source never writes
// again, whatever happens to the target. Publish and AuthorizeHost refuse
// the target and the old attachments while a handoff is unfinished (an old
// attachment authorized again would get a new user, and a new client, which
// no entry cuts off), but for a newer host binding of the target, whose
// Promote then finishes the handoff; and Unpublish of the target forgets
// the intent only while nothing of the source was blocklisted yet (an abort
// before the handoff).

// handoffStep is how far a handoff went.
type handoffStep string

const (
	stepIntent    handoffStep = "intent"
	stepExcluding handoffStep = "excluding"
	stepExcluded  handoffStep = "excluded"
	stepRevoked   handoffStep = "revoked"
	stepUnlocked  handoffStep = "unlocked"
	stepGranted   handoffStep = "granted"
)

// handoffSteps orders the steps.
var handoffSteps = []handoffStep{stepIntent, stepExcluding, stepExcluded, stepRevoked, stepUnlocked, stepGranted}

func (s handoffStep) before(o handoffStep) bool {
	return slices.Index(handoffSteps, s) < slices.Index(handoffSteps, o)
}

// handoff is a volume's writer handoff to a target attachment, in its
// record.
type handoff struct {
	Target string `json:"target"`
	Epoch  int64  `json:"epoch"`
	// Attempts counts the Promotes that worked on it.
	Attempts int `json:"attempts"`
	// Old are the attachments the target takes over from, each with the
	// client instances (ip:port/nonce) blocklisted for it.
	Old   map[string][]string `json:"old"`
	Step  handoffStep         `json:"step"`
	Since time.Time           `json:"since"`
	Done  *time.Time          `json:"done,omitempty"`
}

// handoffReason is the fence obligations' reason.
const handoffReason = "WriterHandoff"

// unfinished reports whether h is a handoff in progress.
func (h *handoff) unfinished() bool { return h != nil && h.Done == nil }

// involves reports whether att is h's target or one of its old
// attachments.
func (h *handoff) involves(att string) bool {
	_, old := h.Old[att]
	return h.Target == att || old
}

// advance moves h to step s, never back.
func (h *handoff) advance(s handoffStep) {
	if h.Step.before(s) {
		h.Step = s
	}
}

// handOff runs steps 1 to 4 of the handoff of volume id to target att at
// epoch, saving the record after each; rec.Tracker is saved unpromoted.
// The caller holds the record's lock and makes step 5.
func (r *Runtime) handOff(ctx context.Context, l *locked, rec *record, id, att string, epoch int64) (*handoff, error) {
	h := rec.Handoff
	if h == nil || h.Target != att || h.Epoch != epoch {
		h = &handoff{Target: att, Epoch: epoch, Old: map[string][]string{}, Step: stepIntent, Since: time.Now().UTC()}
		for o, a := range rec.Attachments {
			if o != att && !a.Released && a.Epoch < epoch {
				h.Old[o] = slices.Clone(a.Clients)
			}
		}
	}
	h.Attempts++
	rec.Handoff = h
	save := func(step handoffStep) error {
		h.advance(step)
		if err := l.save(rec); err != nil {
			return err
		}
		return faults.Hit("rbdruntime.handoff." + string(step))
	}
	if err := save(stepIntent); err != nil {
		return nil, err
	}
	r.log.Info("writer handoff", "volume", id, "target", att, "epoch", epoch, "old", slices.Sorted(maps.Keys(h.Old)), "step", h.Step, "attempt", h.Attempts)

	// 2. The old writer's client instances, blocklisted and verified.
	found, err := r.oldInstances(l.ioctx, rec, h)
	if err != nil {
		return nil, err
	}
	for o, addrs := range found {
		h.Old[o] = mergeAddrs(h.Old[o], addrs)
	}
	// Recorded before any entry is added: from here on the source may be
	// cut off, and an abort no longer forgets the handoff.
	if err := save(stepExcluding); err != nil {
		return nil, err
	}
	b := r.newFenceBatch(ctx, rec, id, handoffReason, epoch-1)
	for _, o := range slices.Sorted(maps.Keys(h.Old)) {
		for _, addr := range h.Old[o] {
			if err := b.add(attachmentHolder(o), false, addr); err != nil {
				return nil, err
			}
		}
	}
	if err := b.establish(); err != nil {
		return nil, err
	}
	if len(b.keys) > 0 {
		if err := r.cluster.blocklisted(len(b.keys)); err != nil {
			return nil, err
		}
	}
	if err := save(stepExcluded); err != nil {
		return nil, err
	}

	// 3. The old attachments' credentials.
	for _, o := range slices.Sorted(maps.Keys(h.Old)) {
		if rec.Attachments[o].Serial == 0 {
			continue // never authorized: no user
		}
		addrs, err := r.revokeUsers(o, rec.Attachments[o], b)
		if err != nil {
			return nil, err
		}
		h.Old[o] = mergeAddrs(h.Old[o], addrs)
	}
	if err := b.establish(); err != nil {
		return nil, err
	}
	for o := range h.Old {
		rec.Attachments[o].revoked()
	}
	r.sessionCache.forget()
	if err := save(stepRevoked); err != nil {
		return nil, err
	}

	// 4. The lock, only from a verified old holder. Once broken, the
	// target may take it: a Promote again does not look at it.
	if h.Step.before(stepUnlocked) {
		header, lockers, err := imageLockers(l.ioctx)
		if err != nil {
			return nil, err
		}
		cut := map[string]bool{}
		for _, addrs := range h.Old {
			for _, a := range addrs {
				cut[a] = true
			}
		}
		for _, c := range lockers {
			if a, err := canonAddr(c.addr); err != nil || !cut[a] {
				return nil, status.Errorf(codes.FailedPrecondition, "the image's exclusive lock is held by %s at %s, not by a client of %s that the handoff cut off: refusing to break it", c.locker, c.addr, strings.Join(slices.Sorted(maps.Keys(h.Old)), ", "))
			}
		}
		for _, c := range lockers {
			if err := breakLock(l.ioctx, header, c); err != nil {
				return nil, err
			}
			r.log.Info("broke the old writer's exclusive lock", "volume", id, "owner", c.locker, "addr", c.addr)
		}
		// The caps upgrade comes next (Promote): in this write, so that a
		// Fence knows of one that nobody recorded as done.
		rec.Attachments[att].UpgradeBegun = true
		if err := save(stepUnlocked); err != nil {
			return nil, err
		}
	}
	return h, nil
}

// oldInstances returns the client instances of h's old attachments, by
// attachment: their users' monitor sessions' addresses, and the watchers
// and lock owners of the image whose global id such a session has. A lock
// owner that no session names, and that h does not hold already, fails it
// (Unavailable): the owner may be an old client between monitors, which
// a later Promote attributes, or a client the handoff must not cut off.
func (r *Runtime) oldInstances(ioctx *rados.IOContext, rec *record, h *handoff) (map[string][]string, error) {
	users := map[string]string{}
	for o := range h.Old {
		users[rec.Attachments[o].entity(o)] = o
	}
	ss, err := r.cluster.sessions()
	if err != nil {
		return nil, err
	}
	found := map[string][]string{}
	byGID := map[int64]string{}
	for _, s := range ss {
		if o, ok := users[s.Entity]; ok {
			found[o] = mergeAddrs(found[o], s.Addrs)
			byGID[s.GID] = o
		}
	}
	ws, err := r.cluster.watchers(ioctx)
	if err != nil {
		return nil, err
	}
	for _, w := range ws {
		if o, ok := byGID[w.Id]; ok {
			found[o] = mergeAddrs(found[o], []string{w.Addr})
		}
	}
	if !h.Step.before(stepUnlocked) {
		// The lock was broken: its owner now is the target's.
		return found, nil
	}
	_, lockers, err := imageLockers(ioctx)
	if err != nil {
		return nil, err
	}
	known := map[string]bool{}
	for _, addrs := range h.Old {
		for _, a := range addrs {
			known[a] = true
		}
	}
	for _, c := range lockers {
		if o, ok := byGID[c.gid]; ok {
			found[o] = mergeAddrs(found[o], []string{c.addr})
			continue
		}
		if a, err := canonAddr(c.addr); err == nil && known[a] {
			continue
		}
		return nil, status.Errorf(codes.Unavailable, "the image's exclusive lock is held by %s at %s, which no session of %s names (yet): not handing over", c.locker, c.addr, strings.Join(slices.Sorted(maps.Keys(h.Old)), ", "))
	}
	return found, nil
}

// mergeAddrs adds the canonical forms of addrs to have, sorted, once each.
func mergeAddrs(have, addrs []string) []string {
	set := map[string]bool{}
	for _, a := range have {
		set[a] = true
	}
	for _, a := range addrs {
		if c, err := canonAddr(a); err == nil {
			set[c] = true
		}
	}
	return slices.Sorted(maps.Keys(set))
}

// setCaps sets cephx user entity's caps to an attachment's of the image
// imageID in namespace ns, from networks, read-only or read-write
// (rbdconn.Caps). The user must exist: auth caps never creates one.
func (c *cluster) setCaps(entity, ns, imageID string, networks []string, readOnly bool) error {
	ok, err := c.entityExists(entity)
	if err != nil {
		return err
	}
	if !ok {
		return status.Errorf(codes.FailedPrecondition, "the attachment's user %s is gone (unpublished or fenced)", entity)
	}
	mon, osd := rbdconn.Caps(c.pool, ns, ImageName, imageID, networks, readOnly)
	_, err = c.mon(map[string]any{"prefix": "auth caps", "entity": entity, "caps": []string{"mon", mon, "osd", osd}})
	return err
}

// QualifiedCephReleases are the Ceph releases ("major.minor") the writer
// handoff was qualified on (Config.ExperimentalWriterHandoff).
var QualifiedCephReleases = []string{"20.2"}

// writerHandoffQualified reports whether every daemon of the cluster runs
// a qualified release (QualifiedCephReleases), and the versions it found.
func (c *cluster) writerHandoffQualified() (bool, []string, error) {
	out, err := c.mon(map[string]any{"prefix": "versions", "format": "json"})
	if err != nil {
		return false, nil, err
	}
	var v struct {
		Overall map[string]int `json:"overall"`
	}
	if err := json.Unmarshal(out, &v); err != nil {
		return false, nil, fmt.Errorf("decoding the cluster's versions: %w", err)
	}
	ok := len(v.Overall) > 0
	var seen []string
	for ver := range v.Overall {
		// "ceph version 20.2.4 (<sha>) tentacle (stable)"
		seen = append(seen, ver)
		f := strings.Fields(ver)
		if len(f) < 3 {
			ok = false
			continue
		}
		parts := strings.SplitN(f[2], ".", 3)
		if len(parts) < 2 || !slices.Contains(QualifiedCephReleases, parts[0]+"."+parts[1]) {
			ok = false
		}
	}
	slices.Sort(seen)
	return ok, seen, nil
}
