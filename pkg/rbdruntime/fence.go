// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Fence revokes every holder at an epoch ≤ up_to: the tracker refuses them, and
// their clients are cut off (Runtime.cut), whatever became of their hosts. So it is
// done once it answers, for the client that nobody ever saw too, and waits for no
// word of a host. host_exclusion_required asks for nothing more, and host_addresses
// are ignored: no client states them.
//
// Fenced means in effect. The watermark is recorded once the clients are cut
// off and their entries read back, so a Fence that dies before leaves the holder
// one, and every later one RELEASE_REQUIRED.
//
// The volume's record judges the call first (subject.Record.Fence): one that it
// refuses, or that changes nothing, cuts nothing off.
func (r *Runtime) Fence(ctx context.Context, req *volumeruntimev1alpha1.FenceRequest) (*volumeruntimev1alpha1.FenceResponse, error) {
	ctx, end, err := r.calls.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	id, upTo := req.GetVolumeId(), req.GetUpToEpoch()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	var fenced []string
	err = r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		rc, err := rec.subject(id)
		if err != nil {
			return err
		}
		if ok, err := rc.Fence(req); err != nil || !ok {
			return err
		}
		fenced = rec.endedBy(rc.State(), upTo)
		if err := r.cut(ctx, l, rec, id, fenced, cause{reason: req.GetReason(), upTo: upTo, assignment: req.GetDelegation().GetAssignmentUid()}, true); err != nil {
			return err
		}
		rec.setFenced(rc)
		if err := l.save(rec); err != nil {
			return err
		}
		if rec.Phase == phaseReady {
			r.reapImage(ctx, id, func() (string, error) { return imageID(l.ioctx) })
		}
		return faults.Hit("rbdruntime.fence.recorded")
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.answer("Fence", id, req.GetDelegation(), err)
	}
	r.log.Info("fenced", "volume", id, "upToEpoch", upTo, "holders", fenced, "reason", req.GetReason())
	return &volumeruntimev1alpha1.FenceResponse{}, nil
}

// endedBy are the attachments that a Fence up to upTo ends, once st has it: every holder
// up to there, and the half promoted targets of a prepared delegation that ended with it.
func (r *record) endedBy(st *subject.SubjectState, upTo int64) []string {
	ends := holdersUpTo(st, upTo)
	for _, att := range r.raisedUnder(st) {
		ends[att] = true
	}
	return slices.Sorted(maps.Keys(ends))
}

// setFenced puts rc's state in the record after a Fence, or a forced Unfence.
func (r *record) setFenced(rc *subject.Record) {
	r.setSubject(rc)
	if r.Tracker == nil {
		return // a forced Unfence of a cell that never had the volume
	}
	// The targets that ended with a prepared delegation are released there. Their cell
	// may be lost, and never ask for it.
	for _, att := range r.Tracker.ReleasedIDs {
		r.release(att)
	}
}

// cause is why clients are cut off, for their obligations (fenceRef).
type cause struct {
	reason string
	// upTo and assignment name the Fence: its up_to_epoch, and the assignment of the cell
	// that called it. Empty for a verb, and the assignment also for central's Fence.
	upTo       int64
	assignment string
}

// cut cuts off every client of the attachments atts of volume id, and marks them so
// in rec (attachment.Cut), which the caller saves before it relies on that. In this
// order:
//
//  1. the entry for each address that a credential of them came with is put on the
//     cluster's fence record, added to the OSD blocklist until 2106, and read back
//     (block). From here on none of their clients writes, whether it ever had a
//     session or not;
//  2. their users are revoked. With keep, the one whose key a host has stays, without
//     access to any data, until the entry goes, or its host says that it needs it no
//     more (late): a host that comes back needs it to learn that it is excluded
//     (rbdconn.ExcludedCaps). The entries exclude it, never the caps;
//  3. their exclusive locks of the image are broken: the next holder's client may not
//     blocklist their owner, which it would want to first.
//
// A krbd client has no blocklist latch, and writes again once its entry is gone. So
// the entries stay, whatever DeleteVolume or a restart do, until Ceph shows that no
// client can write any more (endBlocks), or an operator releases them (ReleaseFence, a
// forced Unfence). Nothing that a host says ends one. Nobody waits for that: an entry in
// effect owes nothing (limit.go).
//
// Those marked before are left alone: their entries may have gone since.
func (r *Runtime) cut(ctx context.Context, l *locked, rec *record, id string, atts []string, why cause, keep bool) error {
	atts = rec.uncut(atts)
	if len(atts) == 0 {
		return nil
	}
	if err := faults.Hit("rbdruntime.cut.read"); err != nil {
		return err
	}
	// The host has to name its clients still, or to say that none is left.
	ss, err := r.cluster.sessions()
	if err != nil {
		return err
	}
	for _, att := range atts {
		a := rec.Attachments[att]
		for _, s := range ss {
			if a.authorized() && s.Entity == a.entity(att) {
				a.saw(s.Addrs)
			}
		}
	}
	if err := r.block(ctx, l, rec, id, atts, why); err != nil {
		return err
	}
	if err := faults.Hit("rbdruntime.cut.blocked"); err != nil {
		return err
	}
	return r.end(l, rec, id, atts, keep)
}

// uncut are those of atts that have, or had, a user, and are not marked as cut off.
func (r *record) uncut(atts []string) []string {
	return slices.DeleteFunc(slices.Clone(atts), func(att string) bool {
		a := r.Attachments[att]
		return a == nil || a.Cut || a.Serial == 0 // without a serial it never had a user
	})
}

// end does steps 2 and 3 of cut, and marks atts. Without step 1 it blocks nobody: their
// clients write on for as long as the OSDs take their tickets. That is for a forced
// Unfence only.
func (r *Runtime) end(l *locked, rec *record, id string, atts []string, keep bool) error {
	// A call that had the lock since may have found no obligation, and give the user
	// more caps yet. Its RaisePending is not in rec (checkNotEnded).
	if err := l.held(); err != nil {
		return err
	}
	for _, att := range atts {
		if err := r.revokeUsers(l.ioctx, id, att, rec.Attachments[att], keep); err != nil {
			return err
		}
	}
	if err := faults.Hit("rbdruntime.cut.revoked"); err != nil {
		return err
	}
	if err := r.breakCutLocks(l.ioctx, rec, id, atts); err != nil {
		return err
	}
	for _, att := range atts {
		a := rec.Attachments[att]
		a.Cut = true
		if a.Binding != nil {
			a.Binding.State = bindingRevoked
		}
	}
	r.sessionCache.forget()
	return nil
}

// block blocklists every address that a credential of atts came with, until 2106,
// and returns once each entry was read back, and the OSD map with it is here: the
// provider's next operation, and the next holder's, carry its epoch, so no OSD
// serves them before it refuses the clients that are blocked. If the call has lost the
// volume's lock it records and blocks nothing: the Fence may have ended meanwhile, and
// nobody would end the block.
func (r *Runtime) block(ctx context.Context, l *locked, rec *record, id string, atts []string, why cause) error {
	b := r.newFenceBatch(ctx, rec, id, why.reason, why.upTo)
	b.assignment, b.held = why.assignment, l.held
	var es []exclusion
	for _, att := range atts {
		for _, ip := range rec.Attachments[att].Addresses {
			es = append(es, exclusion{holder: attachmentHolder(att), addr: clientEntry(ip)})
		}
	}
	if len(es) == 0 {
		return nil
	}
	if err := errors.Join(b.addAll(es)...); err != nil {
		return err
	}
	if err := b.establish(); err != nil {
		return err
	}
	for _, e := range es {
		r.log.Warn("blocked an address: every client that states it is cut off for good. A disk of another volume that happens to have the same one gets I/O errors, until its Machine starts anew or its volume is fenced",
			"volume", id, "holder", e.holder, "entry", e.addr, "reason", why.reason)
	}
	return r.cluster.blocklisted(len(es))
}

// breakCutLocks breaks the exclusive locks of the image whose owners state an address
// of atts. That by itself blocklists nobody: only a client that takes the lock from its
// owner does.
func (r *Runtime) breakCutLocks(ioctx *rados.IOContext, rec *record, id string, atts []string) error {
	over := map[netip.Addr]bool{}
	for _, att := range atts {
		for _, ip := range rec.Attachments[att].Addresses {
			over[ip] = true
		}
	}
	if len(over) == 0 {
		return nil
	}
	header, owners, err := imageLockers(ioctx)
	if err != nil {
		return err
	}
	for _, c := range owners {
		ip, err := addrIP(c.addr)
		if err != nil || !over[ip] {
			continue
		}
		if err := breakLock(ioctx, header, c); err != nil {
			return err
		}
		r.log.Info("broke the exclusive lock of a client that is cut off", "volume", id, "owner", c.locker, "addr", c.addr)
	}
	return nil
}

// revokeUsers ends the access of the cephx users of attachment att of volume id, 1 to
// a.Serial. The last is the one a credential was given of; an earlier one exists only
// if a call made it after it lost the volume's lock: nobody has its key.
//
// The users are deleted. With keep, the one whose key a host has stays, and is left
// with rbdconn.ExcludedCaps. One that a call may still give more caps (RaisePending)
// is deleted all the same: that call may have lost the volume's lock and come after
// this one, and only a user that is gone gets none.
func (r *Runtime) revokeUsers(ioctx *rados.IOContext, id, att string, a *attachment, keep bool) error {
	for s := int64(1); s <= a.Serial; s++ {
		entity, last := "client."+rbdconn.User(att, s), s == a.Serial
		if last && a.UserKept && keep {
			continue
		}
		exists, on, err := r.cluster.userOn(entity, id)
		if err != nil {
			return err
		}
		if !exists || !on {
			continue
		}
		if last && keep && a.given() && a.Binding.State == bindingIssued && !a.RaisePending {
			image, err := imageID(ioctx)
			if err == nil {
				if err := r.cluster.exclude(entity, id, image, a.Binding.scope()); err != nil {
					return err
				}
				a.UserKept = true
				continue
			}
			if !errors.Is(err, rbd.ErrNotFound) {
				return err
			}
		} else if last && keep {
			r.log.Warn("the user is deleted, not kept: its host cannot let go of the volume if its client has to log in again", "volume", id, "attachment", att, "user", rbdconn.User(att, s))
		}
		if err := r.cluster.deleteUser(entity); err != nil {
			return err
		}
	}
	return nil
}

// imageClient is a watcher or a lock owner of the image.
type imageClient struct {
	gid  int64
	addr string
	what string
	// locker and cookie name a lock owner's lock.
	locker, cookie string
}

// imageLock is librbd's exclusive lock on an image's header.
const imageLock = "rbd_lock"

// imageLockers returns the image's header object and the owners of its
// exclusive lock; none without an image.
func imageLockers(ioctx *rados.IOContext) (string, []imageClient, error) {
	imageID, err := imageID(ioctx)
	if errors.Is(err, rbd.ErrNotFound) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	header := "rbd_header." + imageID
	info, err := ioctx.ListLockers(header, imageLock)
	if err != nil {
		return "", nil, fmt.Errorf("listing the image's lockers: %w", err)
	}
	var out []imageClient
	for i := range info.Clients {
		gid, err := strconv.ParseInt(strings.TrimPrefix(info.Clients[i], "client."), 10, 64)
		if err != nil {
			continue
		}
		out = append(out, imageClient{gid: gid, addr: info.Addrs[i], what: "lock owner", locker: info.Clients[i], cookie: info.Cookies[i]})
	}
	return header, out, nil
}

// bareAddr strips an address's messenger type (rbdconn.BareAddr).
func bareAddr(addr string) string { return rbdconn.BareAddr(addr) }
