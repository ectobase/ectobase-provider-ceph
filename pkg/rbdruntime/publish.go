// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"reflect"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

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
			key, err = r.cluster.ensureUser(att, id, imageID, req.GetReadOnly())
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
	return &volumeruntimev1alpha1.UnpublishResponse{}, nil
}

// Promote makes a migration target the active holder; Ceph-side nothing
// changes (spec §3).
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
		if reflect.DeepEqual(before, rec.Tracker) {
			// Promoted already: nothing new is granted.
			return nil
		}
		// The promotion makes a new writer active: granted only while the
		// pool's fence integrity holds (admission.go).
		if r.beforeGrant != nil {
			if err := r.beforeGrant(); err != nil {
				return err
			}
		}
		return r.grantUnderFenceIntegrity(ctx, "Promote", id, func() error { return l.save(rec) })
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.grpcError(err)
	}
	return &volumeruntimev1alpha1.PromoteResponse{}, nil
}
