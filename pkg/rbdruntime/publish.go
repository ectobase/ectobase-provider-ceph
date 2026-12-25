// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"reflect"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/internal/grant"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// connection is volume id's connection, without a credential.
func (r *Runtime) connection(id string) *rbdconn.Connection {
	return &rbdconn.Connection{Pool: r.cfg.Pool, Namespace: id, Image: ImageName, MonHost: r.cluster.monHost, FSID: r.cluster.fsid}
}

// Publish admits an attachment and returns its volume's connection (spec
// §3). It makes no cephx user and answers no credential: no host can use
// the volume until AuthorizeHost (binding.go). Repeated, it checks the
// volume, its image and the fence integrity again.
func (r *Runtime) Publish(ctx context.Context, req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error) {
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	att, id := req.GetAttachmentId(), req.GetVolumeId()
	if err := validID("attachment_id", att); err != nil {
		return nil, err
	}
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	mode, err := grant.Mode(req.GetMode())
	if err != nil {
		return nil, err
	}
	err = r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		r.compact(rec, id)
		rc, err := rec.subject(id)
		if err != nil {
			return err
		}
		if err := rc.CheckDelegation(req); err != nil {
			return err
		}
		if rec.Phase != phaseReady {
			return status.Errorf(codes.FailedPrecondition, "volume %s is %s; only a READY volume can be published", id, rec.Phase)
		}
		if err := rc.Acquire(req); err != nil {
			return err
		}
		stored := rec.Attachments[att]
		if stored != nil && stored.ReadOnly != req.GetReadOnly() {
			return eristatus.Conflict("attachment %s is already published with read_only=%v", att, stored.ReadOnly)
		}
		imageID, err := r.checkImage(l.ioctx, id, rec)
		if err != nil {
			return err
		}
		if err := r.checkAdmission("Publish", id); err != nil {
			return err
		}
		if stored == nil {
			if ref := req.GetDelegation(); ref != nil {
				if err := r.checkObligationLimit(ref.GetCellUid()); err != nil {
					return err
				}
			}
			if rec.Attachments == nil {
				rec.Attachments = map[string]*attachment{}
			}
			rec.Attachments[att] = &attachment{Epoch: req.GetEpoch(), Mode: mode, ReadOnly: req.GetReadOnly()}
			rec.setSubject(rc)
			if err := l.save(rec); err != nil {
				return err
			}
		}
		r.reapSnapshots(ctx, id, imageID)
		return nil
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.answer("Publish", id, req.GetDelegation(), err)
	}
	return &volumeruntimev1alpha1.PublishResponse{Connection: r.connection(id).Proto()}, nil
}

// Unpublish releases an attachment for good, on its host's word (statement.go),
// and deletes its users. It blocklists nobody, but an attachment whose host
// restarted since, or was cut off (letGo). An attachment
// that is fenced or released already, or that no host was given a credential for,
// needs no
// statement; one that comes all the same ends the obligations of the clients it
// says are gone. Neither does a migration target that no Promote began to give
// write access (attachment.neverRaised): its host may be lost, and its credential
// can change nothing (rbdconn.Caps).
//
// The tombstone it leaves refuses a Publish it overtook, also on a volume that
// does not exist (yet). In a live migration the guest waits for the Promote that
// comes next: the users are deleted after that.
//
// Of a base grant (ends_delegation) it ends the delegation, once every holder up
// to its end is released or fenced. One that was only prepared ends at once, and a
// target of it that a Promote began to give write access is cut off.
func (r *Runtime) Unpublish(ctx context.Context, req *volumeruntimev1alpha1.UnpublishRequest) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	att, id := req.GetAttachmentId(), req.GetVolumeId()
	if err := validID("attachment_id", att); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "Unpublish needs the volume_id: a volume's attachments live in its record")
	}
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	// A delegation is of a volume that exists.
	delegated := req.GetDelegation() != nil || req.GetEndsDelegation() != nil
	withLock := r.store.withRecordLock
	if delegated {
		withLock = r.store.withLock
	}
	resp := &volumeruntimev1alpha1.UnpublishResponse{}
	err := withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		switch {
		case rec != nil:
		case delegated:
			return errNoVolume
		case l.unborn != nil:
			rec = l.unborn
		default:
			rec = &record{Phase: phaseUnborn}
		}
		changed := r.compact(rec, id)
		before, known := rec.Tracker, rec.Attachments[att] != nil
		rc, err := rec.subject(id)
		if err != nil {
			return err
		}
		ended := rc.Ended(req)
		reader := rc.NeverWrote(att) && rec.Attachments[att].neverRaised()
		gone, err := rc.Release(req)
		if err != nil {
			return err
		}
		if len(gone) == 0 {
			return nil
		}
		if !ended && req.GetEndsDelegation() == nil && slices.Contains(gone, att) {
			err := r.letGo(ctx, l, rec, id, att, req.GetStatements(), !reader)
			if a := rec.Attachments[att]; reader && slices.Contains([]string{eristatus.ReasonReleaseRequired, eristatus.ReasonReleaseUnsure}, eristatus.Reason(err)) {
				r.log.Info("a migration target that never could write is released without its host's word", "volume", id, "attachment", att, "clients", a.Clients)
				// Nobody has to exclude them. What an incident excluded stays, until
				// the host lets go of it.
				a.Clients, err = nil, nil
			}
			if err != nil {
				return err
			}
		} else if err := r.late(ctx, rec, id, att, req.GetStatements()); err != nil {
			return err
		}
		if req.GetEndsDelegation() != nil {
			if err := r.cut(ctx, l, rec, id, rec.raisedUnder(rc.State()), reasonDelegationEnded, 0, true); err != nil {
				return err
			}
		}
		for _, g := range gone {
			rec.release(g)
		}
		if rec.setSubject(rc); !known && epochOver(before, req.GetEpoch()) {
			// It was dropped (compact), or never published. Its tombstone would refuse
			// nothing that the epochs do not, and nobody would ever take it away.
			rec.Tracker.ReleasedIDs = slices.DeleteFunc(rec.Tracker.ReleasedIDs, func(id string) bool { return id == att && !slices.Contains(before.ReleasedIDs, id) })
			changed = changed || !reflect.DeepEqual(before, rec.Tracker)
		} else {
			changed = true
		}
		if err := rec.said(id, att); err != nil {
			return err
		}
		epoch := req.GetEpoch()
		if a := rec.Attachments[att]; a != nil {
			epoch = a.Epoch
		}
		resp.Fenced = epoch <= rec.Tracker.FencedUpTo
		resp.Outcome = rec.Attachments[att].outcome()
		if a := rec.Attachments[att]; a != nil {
			resp.Excluded = a.Over
		}
		if changed {
			if err := l.save(rec); err != nil {
				return err
			}
		}
		if err := faults.Hit("rbdruntime.release.recorded"); err != nil {
			return err
		}
		// The user of a target that never could write goes in any case: its host
		// may still have the key. And no target could map the volume beside a dead
		// client's lock.
		if a := rec.Attachments[att]; rec.targetWaits() && !a.neverRaised() && (a == nil || len(a.DeadLocks) == 0) {
			return nil
		}
		return r.tidy(ctx, l, id)
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.answer("Unpublish", id, req.GetDelegation(), err)
	}
	return resp, nil
}

// Promote makes a migration target the active holder (spec §3), on the host
// binding it is authorized for: another host, or an earlier revision, moves
// nothing. A read-write target's user gets its read-write caps here.
//
// It cuts nobody off. While an earlier holder is neither released nor fenced it
// is RELEASE_REQUIRED, and that is the last check: who hears of it ends the
// source, and must not do so for a Promote that fails anyway.
//
// A Promote can be refused after it gave the caps: for an incident, or a fence
// on the target's host, recorded meanwhile. It takes them back, but a ticket that
// the target's client got in between stays good until it expires. UpgradeBegun,
// saved before the caps are given, keeps that on record for good: the target
// counts as a writer. Only it could write then. The caps are given only once no
// earlier holder is left, and nobody else gets write access before the target
// itself is released, by a statement that names its client, or fenced
// (raisedBeside), or cut off with the prepared delegation it is of (raisedUnder).
//
// A target that a Fence began to cut off gets no caps: that is Unavailable
// (errUserEnded), until the Fence is repeated. Core then asks again, and changes nothing.
//
// As the previous writer of a later target it does not count (rc.PreviousWriter):
// its host makes the device writable only after a Promote that was OK, and that
// is on record before the answer.
func (r *Runtime) Promote(ctx context.Context, req *volumeruntimev1alpha1.PromoteRequest) (*volumeruntimev1alpha1.PromoteResponse, error) {
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	att, id := req.GetAttachmentId(), req.GetVolumeId()
	if err := validID("attachment_id", att); err != nil {
		return nil, err
	}
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	unfinished := false
	resp := &volumeruntimev1alpha1.PromoteResponse{}
	err := r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		rc, err := rec.subject(id)
		if err != nil {
			return err
		}
		if err := rc.CheckDelegation(req); err != nil {
			return err
		}
		a := rec.Attachments[att]
		if a == nil && epochOver(rec.Tracker, req.GetEpoch()) {
			return rc.Promote(req) // refused: FENCED or STALE_EPOCH
		}
		if a == nil {
			return status.Errorf(codes.NotFound, "attachment %s of volume %s not found", att, id)
		}
		if a.Epoch != req.GetEpoch() {
			return eristatus.Conflict("attachment %s is published for volume %s at epoch %d", att, id, a.Epoch)
		}
		// The epoch first, then the binding the caller promotes on; whether an
		// earlier holder is left, last.
		held := rc.Promote(req)
		// Counts only if the call is OK.
		resp.PreviousWriter = rc.PreviousWriter(a.Epoch)
		if held != nil && eristatus.Reason(held) != eristatus.ReasonReleaseRequired {
			return held
		}
		if a.Released {
			return held // it has no binding, and its Promote moves nothing
		}
		if err := r.promotable(att, a, req); err != nil {
			return err
		}
		before := rec.Tracker
		changed := rec.setSubject(rc)
		unfinished = rec.unfinished()
		if held == nil && !changed {
			return nil // promoted already: nothing new is granted
		}
		if held != nil {
			// The new writer would be refused while the fence integrity does not
			// hold: said before the source is ended for it.
			if err := r.checkFenceIntegrity(ctx, "Promote", id); err != nil {
				return err
			}
			return held
		}
		if r.beforeGrant != nil {
			if err := r.beforeGrant(); err != nil {
				return err
			}
		}
		promoted := rec.Tracker
		upgrade := a.Mode == subject.MigrationTarget && !a.ReadOnly
		setCaps := func(readOnly bool) error {
			if !upgrade {
				return nil
			}
			imageID, err := imageID(l.ioctx)
			if err != nil {
				return err
			}
			return r.cluster.setCaps(a.entity(att), id, imageID, a.Binding.scope(), readOnly)
		}
		begun, pending := a.UpgradeBegun, a.RaisePending
		if upgrade {
			rec.Tracker = before
			if !begun || !pending {
				a.UpgradeBegun, a.RaisePending = true, true
				if err := l.save(rec); err != nil {
					return err
				}
			}
			if err := r.checkNotEnded(id, att, a); err != nil {
				// This call gave nothing.
				a.UpgradeBegun, a.RaisePending = begun, pending
				return errors.Join(err, l.save(rec))
			}
			rec.Tracker = promoted
		}
		if err := r.grantUnderFenceIntegrity(ctx, access{verb: "Promote", volume: id, grant: func() error { return setCaps(false) }, undo: func() {
			// Best effort: UpgradeBegun stands either way.
			if err := setCaps(true); err != nil {
				r.log.Warn("putting the target's caps back after a refused Promote", "volume", id, "attachment", att, "error", err)
			}
		}}); err != nil {
			return err
		}
		a.Promoted, a.RaisePending = upgrade, pending
		if err := l.save(rec); err != nil {
			return err
		}
		if err := faults.Hit("rbdruntime.promote.recorded"); err != nil {
			return err
		}
		r.log.Info("promoted: the target may write", "volume", id, "target", att, "epoch", req.GetEpoch())
		return nil
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.answer("Promote", id, req.GetDelegation(), err)
	}
	if unfinished {
		r.tidyLater(id)
	}
	return resp, nil
}
