// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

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
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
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
			if rec.Requested != size {
				return eristatus.Conflict("volume %s exists with size %d", id, rec.Requested)
			}
			if !rec.Source.equal(sourceOf(src)) {
				return eristatus.Conflict("volume %s exists with another source", id)
			}
			importing = rec.Phase == phaseProvisioning
			info = volumeInfo(id, rec)
			return nil
		}
		if err := createImage(l.ioctx, size); err != nil {
			return err
		}
		rec := &record{Requested: size, Size: size, Source: sourceOf(src), Phase: phaseReady}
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

// ExpandVolume grows a READY volume.
func (r *Runtime) ExpandVolume(ctx context.Context, req *volumeruntimev1alpha1.ExpandVolumeRequest) (*volumeruntimev1alpha1.ExpandVolumeResponse, error) {
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	id, size := req.GetVolumeId(), req.GetSizeBytes()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	var info *volumeruntimev1alpha1.VolumeInfo
	err := r.store.withLock(ctx, id, func(l *locked) error {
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
			if err := resizeImage(l.ioctx, size); err != nil {
				return err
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
func (r *Runtime) DeleteVolume(ctx context.Context, req *volumeruntimev1alpha1.DeleteVolumeRequest) (*volumeruntimev1alpha1.DeleteVolumeResponse, error) {
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	id := req.GetVolumeId()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	r.imports.stop(id)
	err := r.store.withLock(ctx, id, func(l *locked) error {
		if rec := l.rec; rec != nil && rec.Tracker != nil && len(rec.Tracker.Holders) > 0 {
			holders := slices.Sorted(maps.Keys(rec.Tracker.Holders))
			return eristatus.InUse("volume %s is still published to %s", id, strings.Join(holders, ", "))
		}
		ws, err := r.cluster.watchers(l.ioctx)
		if err != nil {
			return err
		}
		if rec := l.rec; rec != nil && rec.Phase == phaseProvisioning && len(ws) > 0 {
			if ws, err = r.dropImportWatchers(ws); err != nil {
				return err
			}
		}
		if len(ws) > 0 {
			return eristatus.InUse("volume %s is open by %d client(s)", id, len(ws))
		}
		if err := purge(l.ioctx, r.log); err != nil {
			return err
		}
		// Users that outlived their Unpublish (spec §3: "deletes leftover
		// per-attachment users").
		if l.rec != nil {
			for att := range l.rec.Attachments {
				if _, err := r.cluster.revokeUser(att, id, r.cfg.BlocklistDuration); err != nil {
					return err
				}
			}
		}
		return l.drop()
	})
	if err != nil && !errors.Is(err, errNoVolume) {
		return nil, r.grpcError(err)
	}
	if err := r.cluster.removeNamespace(id); err != nil {
		return nil, r.grpcError(err)
	}
	return &volumeruntimev1alpha1.DeleteVolumeResponse{}, nil
}

// dropImportWatchers blocklists the watchers a cancelled import left on a
// PROVISIONING volume's image, and returns the others. A PROVISIONING
// volume has no holders (Publish needs READY), so its watchers are the
// import's qemu-img, killed while it had the image open: its watch lingers
// for osd_client_watch_timeout (30 s), and an import must never make a
// volume IN_USE. Those are the watchers with the provider's own entity, or
// with no monitor session left (a dead client). Blocklisting removes the
// watch at once; nothing reconnects from the dead process's address.
func (r *Runtime) dropImportWatchers(ws []rbd.ImageWatcher) ([]rbd.ImageWatcher, error) {
	ss, err := r.cluster.sessions()
	if err != nil {
		return nil, err
	}
	names := map[int64]string{}
	for _, s := range ss {
		names[s.GID] = s.Entity
	}
	var others []rbd.ImageWatcher
	for _, w := range ws {
		if entity, ok := names[w.Id]; ok && entity != "client."+r.cfg.User {
			others = append(others, w)
			continue
		}
		r.log.Info("blocklisting a cancelled import's watcher", "addr", w.Addr, "globalID", w.Id)
		if err := r.cluster.blocklist(w.Addr, r.cfg.BlocklistDuration); err != nil {
			return nil, err
		}
	}
	return others, nil
}
