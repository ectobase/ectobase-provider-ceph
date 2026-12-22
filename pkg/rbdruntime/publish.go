// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"reflect"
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

func (r *Runtime) connection(id, key string) *rbdconn.Connection {
	return &rbdconn.Connection{Pool: r.cfg.Pool, Namespace: id, Image: ImageName, MonHost: r.cluster.monHost, FSID: r.cluster.fsid, Key: key}
}

// Publish admits an attachment and returns its connection (spec §3).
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
	var resp *volumeruntimev1alpha1.PublishResponse
	err = r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		if rec.Phase != phaseReady {
			return status.Errorf(codes.FailedPrecondition, "volume %s is %s; only a READY volume can be published", id, rec.Phase)
		}
		if h := rec.Handoff; h.unfinished() && h.involves(att) {
			// handoff.go: a Promote again finishes it. An old attachment
			// published again would get a new user and a new client that no
			// fence entry cuts off.
			return status.Errorf(codes.Unavailable, "a writer handoff of volume %s to attachment %s is in progress (%s): its Promote finishes it; attachment %s waits", id, h.Target, h.Step, att)
		}
		t, err := rec.tracker(id)
		if err != nil {
			return err
		}
		if err := t.Acquire(id, att, req.GetEpoch(), mode); err != nil {
			return err
		}
		stored := rec.Attachments[att]
		if stored != nil && !stored.Pending && stored.ReadOnly != req.GetReadOnly() {
			return eristatus.Conflict("attachment %s is already published with read_only=%v", att, stored.ReadOnly)
		}
		// The record names the attachment before its user exists, so that
		// whatever fails after, Unpublish and DeleteVolume find the user.
		// The tracker's admission is saved only with the user.
		if stored == nil || stored.Pending {
			if rec.Attachments == nil {
				rec.Attachments = map[string]*attachment{}
			}
			stored = &attachment{Epoch: req.GetEpoch(), Mode: mode, ReadOnly: req.GetReadOnly(), Pending: true}
			rec.Attachments[att] = stored
			if err := l.save(rec); err != nil {
				return err
			}
		}
		imageID, err := r.checkImage(l.ioctx, id, rec)
		if err != nil {
			return err
		}
		// New access is granted only while the pool's fence integrity
		// holds (admission.go). A Publish again of an attachment published
		// already, whose user exists, gives nothing new: core publishes
		// every grant again on each resync, and a running workload is left
		// undisturbed. Under the volume's lock nothing of this provider
		// deletes the user meanwhile.
		var key string
		makeUser := func() error {
			var err error
			// A read-write MIGRATION_TARGET's user may only read until its
			// handoff (handoff.go).
			key, err = r.cluster.ensureUser(att, id, imageID, stored.readOnlyCaps())
			return err
		}
		granted := !stored.Pending && !stored.Released && stored.Epoch == req.GetEpoch()
		if granted {
			if granted, err = r.cluster.entityExists("client." + rbdconn.User(att)); err != nil {
				return err
			}
		}
		if granted {
			err = makeUser()
		} else {
			if r.beforeGrant != nil {
				if err := r.beforeGrant(); err != nil {
					return err
				}
			}
			err = r.grantUnderFenceIntegrity(ctx, "Publish", id, makeUser)
		}
		if errors.Is(err, errCapsConflict) {
			return eristatus.Conflict("attachment %s is already published elsewhere: %v", att, err)
		}
		if errors.Is(err, errKeyTypeRefused) {
			return status.Errorf(codes.FailedPrecondition, "publishing %s: %v; %s", att, err, keyTypeHint(r.cfg.AttachmentKeyType))
		}
		if err != nil {
			return err
		}
		if r.afterUser != nil {
			if err := r.afterUser(); err != nil {
				return err
			}
		}
		stored.Pending = false
		rec.setTracker(t, id)
		if err := l.save(rec); err != nil {
			return err
		}
		r.reapSnapshots(ctx, id, imageID)
		resp = &volumeruntimev1alpha1.PublishResponse{Connection: r.connection(id, key).Proto()}
		return nil
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.grpcError(err)
	}
	return resp, nil
}

// Unpublish releases an attachment and revokes its user: deletes it and
// blocklists its sessions (revokeUser). A session it still has is a
// client that was not unmapped, which may write: it is fenced until 2106, a
// fence obligation an operator releases on evidence (ReleaseFence), like
// a Fence's. Like every cleanup verb it succeeds for unknown volumes and
// attachments.
//
// With holder_released (core: the cell confirmed the holder's teardown,
// after its Unstage), the writer handoff obligations that made this
// attachment an old writer are released too (releaseHolder); without it,
// they stand for an operator, as every other obligation does.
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
		t, err := rec.tracker(id)
		if err != nil {
			return err
		}
		t.Release(id, att)
		// Only this volume's attachment owns the user: an attachment id
		// unknown here may hold a user for another volume.
		if a := rec.Attachments[att]; a != nil {
			a.Released = true
			if h := rec.Handoff; h != nil && h.Target == att && h.Step == stepIntent {
				// An abort before the handoff cut anything of the source
				// off: the source goes on, and may be published again.
				rec.Handoff = nil
			}
			b := r.newFenceBatch(ctx, id, "Unpublish", 0)
			if _, err := r.cluster.revokeUser(att, id, b.addHolder(attachmentHolder(att))); err != nil {
				return err
			}
			if err := b.establish(); err != nil {
				return err
			}
		}
		rec.setTracker(t, id)
		if err := l.save(rec); err != nil {
			return err
		}
		if rec.Phase == phaseReady {
			r.reapImage(ctx, id, func() (string, error) { return imageID(l.ioctx) })
		}
		return nil
	})
	if err != nil && !errors.Is(err, errNoVolume) {
		return nil, r.grpcError(err)
	}
	if req.GetHolderReleased() {
		// The cell confirmed the holder's teardown: a writer handoff's
		// obligations for this attachment go (releaseHolder). Failing, the
		// Unpublish fails and core repeats it.
		if _, err := r.releaseHolder(ctx, id, att); err != nil {
			return nil, r.grpcError(err)
		}
	}
	return &volumeruntimev1alpha1.UnpublishResponse{}, nil
}

// Promote makes a migration target the active holder (spec §3). A
// read-write target first takes the writer authority over from the old
// attachments: the writer handoff (handoff.go), each step persisted and
// idempotent, so a Promote again after a crash or a lost answer goes on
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
		a := rec.Attachments[att]
		if a == nil {
			return status.Errorf(codes.NotFound, "attachment %s of volume %s not found", att, id)
		}
		if a.Epoch != req.GetEpoch() {
			return eristatus.Conflict("attachment %s is published for volume %s at epoch %d", att, id, a.Epoch)
		}
		t, err := rec.tracker(id)
		if err != nil {
			return err
		}
		before := rec.Tracker
		if err := t.Promote(id, req.GetEpoch()); err != nil {
			return err
		}
		rec.setTracker(t, id)
		promoted := rec.Tracker
		if reflect.DeepEqual(before, promoted) {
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
		return r.grantUnderFenceIntegrity(ctx, "Promote", id, func() error {
			if h != nil {
				imageID, err := imageID(l.ioctx)
				if err != nil {
					return err
				}
				if err := faults.Hit("rbdruntime.handoff.granting"); err != nil {
					return err
				}
				if err := r.cluster.setCaps(att, id, imageID, false); err != nil {
					return err
				}
				now := time.Now().UTC()
				a.Promoted, h.Step, h.Done = true, stepGranted, &now
				r.log.Info("writer handoff done: the target may write", "volume", id, "target", att, "epoch", req.GetEpoch(), "old", h.Old)
			}
			rec.Tracker = promoted
			return l.save(rec)
		})
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.grpcError(err)
	}
	return &volumeruntimev1alpha1.PromoteResponse{}, nil
}
