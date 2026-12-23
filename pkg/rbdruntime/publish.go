// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"time"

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
		if h := rec.Handoff; h.unfinished() && h.involves(att) {
			// handoff.go: a Promote again finishes it.
			return status.Errorf(codes.Unavailable, "a writer handoff of volume %s to attachment %s is in progress (%s): its Promote finishes it; attachment %s waits", id, h.Target, h.Step, att)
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
		if err := r.checkAdmission("Publish", id, nil); err != nil {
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

// Unpublish releases an attachment and revokes its credential: its user is
// deleted and its clients are cut off (exclude). One it still has is a
// client that was not unmapped, which may write: it is fenced until 2106, a
// fence obligation an operator releases on evidence (ReleaseFence), like
// a Fence's. Like every cleanup verb it succeeds for unknown volumes and
// attachments.
//
// With holder_released (core: the cell confirmed the holder's teardown,
// after its Unstage), the writer handoff obligations that made this
// attachment an old writer are released too (releaseHolder); without it,
// they stand for an operator, as every other obligation does.
//
// Of a base grant (ends_delegation) it ends the delegation, and every holder up
// to its end is cut off as a Fence of the whole range does.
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
	err := r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return nil
		}
		rc, err := rec.subject(id)
		if err != nil {
			return err
		}
		released, err := rc.Release(req)
		if err != nil {
			return err
		}
		if len(released) == 0 {
			return nil
		}
		if req.GetEndsDelegation() != nil {
			return r.endDelegation(ctx, l, rec, rc, id, released)
		}
		// Only this volume's attachment owns the user: an attachment id
		// unknown here may hold a user for another volume.
		if a := rec.Attachments[att]; a != nil {
			a.Released = true
			if h := rec.Handoff; h != nil && h.Target == att && h.Step == stepIntent {
				// An abort before the handoff cut anything of the source
				// off: the source goes on, and may be published again.
				rec.Handoff = nil
			}
			if err := r.exclude(ctx, l, rec, id, att, "Unpublish", excluding{lenient: true, holderReleased: req.GetHolderReleased()}); err != nil {
				return err
			}
			a.revoked()
		}
		rec.setSubject(rc)
		if err := l.save(rec); err != nil {
			return err
		}
		if rec.Phase == phaseReady {
			r.reapImage(ctx, id, func() (string, error) { return imageID(l.ioctx) })
		}
		return nil
	})
	if err != nil && !errors.Is(err, errNoVolume) {
		return nil, r.answer("Unpublish", id, req.GetDelegation(), err)
	}
	if req.GetHolderReleased() && req.GetEndsDelegation() == nil {
		// The cell confirmed the holder's teardown: a writer handoff's
		// obligations for this attachment go (releaseHolder). Failing, the
		// Unpublish fails and core repeats it.
		if _, err := r.releaseHolder(ctx, id, att); err != nil {
			return nil, r.answer("Unpublish", id, req.GetDelegation(), err)
		}
	}
	return &volumeruntimev1alpha1.UnpublishResponse{}, nil
}

// Promote makes a migration target the active holder (spec §3), on the host
// binding it is authorized for: another host, or an earlier revision, moves
// nothing. A read-write target first takes the writer authority over from
// the old attachments: the writer handoff (handoff.go), each step persisted
// and idempotent, so a Promote again after a crash or a lost answer goes on
// where the last stopped, and one of a promoted target is a no-op.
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
		if a == nil {
			return status.Errorf(codes.NotFound, "attachment %s of volume %s not found", att, id)
		}
		if a.Epoch != req.GetEpoch() {
			return eristatus.Conflict("attachment %s is published for volume %s at epoch %d", att, id, a.Epoch)
		}
		before := rec.Tracker
		if err := rc.Promote(req); err != nil {
			return err
		}
		// The epoch first, then the binding the caller promotes on. One
		// released has none: its Promote moves nothing (the record's answer).
		if !a.Released {
			if err := a.checkBinding(att, req); err != nil {
				return err
			}
		}
		changed := rec.setSubject(rc)
		promoted := rec.Tracker
		if !changed {
			// Promoted already: nothing new is granted.
			return nil
		}
		// A read-write target takes the writer authority over (handoff.go);
		// the record is saved unpromoted until the last step.
		rec.Tracker = before
		// The promotion makes a new writer active: granted only while the
		// pool's fence integrity holds (admission.go).
		if r.beforeGrant != nil {
			if err := r.beforeGrant(); err != nil {
				return err
			}
		}
		var h *handoff
		if a.Mode == subject.MigrationTarget && !a.ReadOnly {
			// Checked first: a Promote refused for the fence integrity cuts
			// nothing of the source off, and the source runs on.
			if err := r.checkFenceIntegrity(ctx, "Promote", id); err != nil {
				return err
			}
			if h, err = r.handOff(ctx, l, rec, id, att, req.GetEpoch()); err != nil {
				return err
			}
		}
		setCaps := func(readOnly bool) error {
			if h == nil {
				return nil
			}
			imageID, err := imageID(l.ioctx)
			if err != nil {
				return err
			}
			return r.cluster.setCaps(a.entity(att), id, imageID, a.Binding.Networks, readOnly)
		}
		if err := r.grantUnderFenceIntegrity(ctx, access{verb: "Promote", volume: id, grant: func() error {
			if err := faults.Hit("rbdruntime.handoff.granting"); err != nil {
				return err
			}
			return setCaps(false)
		}, undo: func() {
			// Best effort: the caller has no answer to resume the guest on.
			if err := setCaps(true); err != nil {
				r.log.Warn("putting the target's caps back after a refused Promote", "volume", id, "attachment", att, "error", err)
			}
		}}); err != nil {
			return err
		}
		if h != nil {
			now := time.Now().UTC()
			a.Promoted, h.Step, h.Done = true, stepGranted, &now
		}
		rec.Tracker = promoted
		if err := l.save(rec); err != nil {
			return err
		}
		if h != nil {
			r.log.Info("writer handoff done: the target may write", "volume", id, "target", att, "epoch", req.GetEpoch(), "old", h.Old)
		}
		return nil
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.answer("Promote", id, req.GetDelegation(), err)
	}
	return &volumeruntimev1alpha1.PromoteResponse{}, nil
}
