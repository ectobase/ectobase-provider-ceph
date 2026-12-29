// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

func validID(kind, id string) error {
	if !rbdconn.ValidID(id) {
		return status.Errorf(codes.InvalidArgument, "%s %q is not a valid id (letters, digits, '.', '_', '-'; at most 63)", kind, id)
	}
	return nil
}

// ociSource returns the request's OCI source, nil without a source.
func ociSource(s *volumeruntimev1alpha1.VolumeSource) (*volumeruntimev1alpha1.OCIImage, error) {
	if s == nil {
		return nil, nil
	}
	oci := s.GetOci()
	if oci == nil {
		return nil, eristatus.Unsupported("the volume source is of a kind this backend does not import; it imports oci-disk")
	}
	if oci.GetReference() == "" {
		return nil, status.Error(codes.InvalidArgument, "the OCI volume source needs a reference")
	}
	return oci, nil
}

func sourceOf(o *volumeruntimev1alpha1.OCIImage) *sourceID {
	if o == nil {
		return nil
	}
	return &sourceID{Reference: o.GetReference(), Digest: o.GetDigest()}
}

func volumeInfo(id string, rec *record) *volumeruntimev1alpha1.VolumeInfo {
	info := &volumeruntimev1alpha1.VolumeInfo{VolumeId: id, SizeBytes: rec.Size, Message: rec.Message, Reason: rec.Reason}
	switch rec.Phase {
	case phaseProvisioning:
		info.State = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING
	case phaseReady:
		info.State = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY
	case phaseFailed:
		info.State = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED
	}
	return info
}

// CreateVolume is asynchronous and idempotent (core spec §4).
func (r *Runtime) CreateVolume(ctx context.Context, req *volumeruntimev1alpha1.CreateVolumeRequest) (*volumeruntimev1alpha1.CreateVolumeResponse, error) {
	ctx, end, err := r.calls.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	id, size := req.GetVolumeId(), req.GetSizeBytes()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	if size <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "size_bytes must be positive, got %d", size)
	}
	if req.GetEncryption() != nil {
		return nil, eristatus.Unsupported("volume %s: encryption at rest is not supported", id)
	}
	src, err := ociSource(req.GetSource())
	if err != nil {
		return nil, err
	}
	if err := r.cluster.ensureNamespace(id); err != nil {
		return nil, r.grpcError(err)
	}
	var info *volumeruntimev1alpha1.VolumeInfo
	importing := false
	err = r.store.withLock(ctx, id, func(l *locked) error {
		if rec := l.rec; rec != nil {
			if rec.Phase == phaseDeleting {
				return status.Errorf(codes.Unavailable, "volume %s is being deleted; create it again once its DeleteVolume succeeded", id)
			}
			if rec.Requested != size {
				return eristatus.Conflict("volume %s exists with size %d", id, rec.Requested)
			}
			if !rec.Source.equal(sourceOf(src)) {
				return eristatus.Conflict("volume %s exists with another source", id)
			}
			// A failed attempt's successor waits for its backoff.
			importing = rec.Phase == phaseProvisioning && (rec.RetryAfter == nil || !time.Now().Before(*rec.RetryAfter))
			info = volumeInfo(id, rec)
			return nil
		}
		if err := createImage(l.ioctx, size); err != nil {
			return err
		}
		rec := &record{Requested: size, Size: size, Source: sourceOf(src), Phase: phaseReady}
		if l.unborn != nil {
			rec.Tracker = l.unborn.Tracker
		}
		if src != nil {
			rec.Phase, rec.Message, importing = phaseProvisioning, "importing "+src.GetReference(), true
		}
		if err := l.save(rec); err != nil {
			return err
		}
		info = volumeInfo(id, rec)
		return nil
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.Unavailable, "volume %s's namespace vanished while it was created", id)
	}
	if err != nil {
		return nil, r.grpcError(err)
	}
	if importing {
		// Starts the import unless it runs in this process; a restarted
		// provider resumes here, with this call's credentials.
		r.startImport(id, proto.CloneOf(src))
	}
	return &volumeruntimev1alpha1.CreateVolumeResponse{Volume: info}, nil
}

// ExpandVolume grows a READY volume that nobody may write to. The volume's record says
// who may (record.writers), and is asked before librbd: that needs the image's exclusive
// lock, and takes an owner without a watch for dead. It would put a running guest's client
// on the blocklist and break its lock, and krbd has no watch for minutes after its host's
// link was away.
func (r *Runtime) ExpandVolume(ctx context.Context, req *volumeruntimev1alpha1.ExpandVolumeRequest) (*volumeruntimev1alpha1.ExpandVolumeResponse, error) {
	ctx, end, err := r.calls.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	id, size := req.GetVolumeId(), req.GetSizeBytes()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	var info *volumeruntimev1alpha1.VolumeInfo
	err = r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		if rec.Phase != phaseReady {
			return status.Errorf(codes.FailedPrecondition, "volume %s is %s; only a READY volume can grow", id, rec.Phase)
		}
		if size < rec.Size {
			return status.Errorf(codes.InvalidArgument, "volume %s is %d bytes and cannot shrink to %d", id, rec.Size, size)
		}
		if size > rec.Size {
			if atts := rec.writers(); len(atts) > 0 {
				return eristatus.Conflict("volume %s is mapped read-write, or may be, by attachment %s: it grows once nobody holds it read-write", id, strings.Join(atts, ", "))
			}
			was, err := resizeImage(l.ioctx, size)
			if errno(err) == int(syscall.EROFS) {
				// A read-write mapping is exclusive (krbd's exclusive
				// option, design §4.24): its owner never gives the lock
				// up, and librbd resizes only under it.
				return eristatus.Conflict("volume %s is mapped read-write (an exclusive kernel client holds its lock): it grows only while no read-write mapping holds it; retry once it is unstaged", id)
			}
			if err != nil {
				return err
			}
			if was != rec.Size {
				r.log.Warn("the image's size differs from its record: a holder resized it", "volume", id, "imageSize", was, "recordSize", rec.Size, "newSize", size)
			}
			rec.Size = size
			if err := l.save(rec); err != nil {
				return err
			}
		}
		info = volumeInfo(id, rec)
		return nil
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.grpcError(err)
	}
	return &volumeruntimev1alpha1.ExpandVolumeResponse{Volume: info}, nil
}

// DeleteVolume removes a volume nobody holds or has open, and everything in
// its namespace (purge). It cancels a running import first: an import is not
// a holder (core spec §4).
//
// It never holds the record's lock across the purge, and answers within
// its deadline: the first call revokes every key and marks the volume
// DELETING under the lock, then purges without it for at most
// Config.PurgeBudget (less with a closer deadline). A purge cut short is
// Unavailable, and the next call goes on with it; the call that finishes it
// drops the record and the namespace. A DELETING volume can be neither
// published nor created again.
func (r *Runtime) DeleteVolume(ctx context.Context, req *volumeruntimev1alpha1.DeleteVolumeRequest) (*volumeruntimev1alpha1.DeleteVolumeResponse, error) {
	ctx, end, err := r.calls.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	id := req.GetVolumeId()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	r.imports.stop(id)
	err = r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec != nil && rec.Phase == phaseDeleting {
			// A retry: the deletion is recorded again (idempotent), had
			// the first call failed to.
			r.noteDeletion(ctx, l, id)
			return nil
		}
		if rec != nil {
			// The state stays in the record until the volume is gone:
			// nothing publishes, or delegates, one being deleted.
			rc, err := rec.subject(id)
			if err != nil {
				return err
			}
			if err := rc.Delete(); err != nil {
				return err
			}
		}
		// This process's import is stopped, and its qemu-img's user
		// revoked. The latest attempt's user, if another process (a
		// crashed one, another provider) left it, is revoked too: its
		// sessions are provably an import's of this volume. Any other
		// watcher, even one of the provider's own entity, may be another
		// provider's live connection, and is never blocklisted.
		if rec != nil && rec.ImportAttempts > 0 {
			if _, err := r.cluster.revokeImport(importUser(id, rec.ImportAttempts), id); err != nil {
				return err
			}
		}
		ws, err := r.cluster.watchers(l.ioctx)
		if err != nil {
			return err
		}
		if len(ws) > 0 {
			return eristatus.InUse("volume %s is open by %d client(s)", id, len(ws))
		}
		// Users that outlived their Unpublish (spec §3: "deletes leftover
		// per-attachment users"), before the purge: no key then reaches
		// the namespace. Every attachment is released or fenced (rc.Delete), so
		// nobody needs to be cut off with them. The monitors say which there are, as
		// the record does not name every attachment there ever was (compact).
		left, err := r.cluster.usersOn(id)
		if err != nil {
			return err
		}
		for i, entity := range left {
			if i > 0 && ctx.Err() != nil {
				return status.Errorf(codes.Unavailable, "volume %s is being deleted: %d users of its former attachments are left, and the next DeleteVolume goes on", id, len(left)-i)
			}
			if err := r.cluster.deleteUser(entity); err != nil {
				return err
			}
			if err := faults.Hit("rbdruntime.delete.user"); err != nil {
				return err
			}
		}
		if rec == nil {
			// A namespace without a record (a crash between them): the
			// record marks the delete all the same.
			rec = &record{}
		}
		r.compact(rec, id)
		rec.Phase, rec.Message, rec.Reason = phaseDeleting, "deleting", ""
		if err := l.save(rec); err != nil {
			return err
		}
		// Before the purge: a restriction of the volume can be retired
		// once its image is verified gone, even after a crash.
		r.noteDeletion(ctx, l, id)
		return nil
	})
	if errors.Is(err, errNoVolume) {
		// Deleted already (a repeat): a recorded deletion's restriction is
		// retired if verified now.
		if _, rerr := r.retireDeleted(ctx, id); rerr != nil {
			r.log.Warn("retiring a deleted volume's integrity restriction", "volume", id, "error", rerr)
		}
		return &volumeruntimev1alpha1.DeleteVolumeResponse{}, nil
	}
	if err != nil {
		return nil, r.grpcError(err)
	}
	done, err := r.purgeVolume(ctx, id)
	if err != nil {
		return nil, r.grpcError(err)
	}
	if !done {
		return nil, status.Errorf(codes.Unavailable, "volume %s is being deleted: its purge goes on with the next DeleteVolume", id)
	}
	err = r.store.withRecordLock(ctx, id, func(l *locked) error {
		if l.rec != nil && l.rec.Phase != phaseDeleting {
			return status.Errorf(codes.Aborted, "volume %s changed while it was deleted", id)
		}
		return l.drop()
	})
	if err != nil {
		return nil, r.grpcError(err)
	}
	if err := r.cluster.removeNamespace(id); err != nil {
		return nil, r.grpcError(err)
	}
	// The volume is gone: a restriction its deletion recorded is retired
	// once verified (volumedeletion.go). Not verified yet (clones the OSDs
	// still trim), or failed: the audits try again; the delete stands.
	if _, err := r.retireDeleted(ctx, id); err != nil {
		r.log.Warn("retiring a deleted volume's integrity restriction", "volume", id, "error", err)
	}
	r.log.Info("deleted", "volume", id)
	return &volumeruntimev1alpha1.DeleteVolumeResponse{}, nil
}

// purgeVolume purges volume id's namespace for at most Config.PurgeBudget,
// and a quarter less than the time ctx has left, so that the call can
// answer in time; it reports whether the namespace is empty. It stops when
// the volume's record is no longer DELETING: another call finished the
// delete.
func (r *Runtime) purgeVolume(ctx context.Context, id string) (bool, error) {
	budget := r.cfg.PurgeBudget
	if dl, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(dl)*3/4)
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	sys, err := r.cluster.ioctx(systemNamespace)
	if err != nil {
		return false, err
	}
	defer sys.Destroy()
	_, oid := recordRef(id)
	still := func() (bool, error) {
		rec, _, err := readRecord(sys.IOContext, oid)
		return rec != nil && rec.Phase == phaseDeleting, err
	}
	return r.cluster.purge(ctx, id, still, r.log)
}
