// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/ceph/go-ceph/rados"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Fence revokes every holder at an epoch ≤ up_to: the tracker refuses
// them, their users are deleted and their live sessions blocklisted.
func (r *Runtime) Fence(ctx context.Context, req *volumeruntimev1alpha1.FenceRequest) (*volumeruntimev1alpha1.FenceResponse, error) {
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	id, upTo := req.GetVolumeId(), req.GetUpToEpoch()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	var fenced []string
	err := r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		t, err := rec.tracker(id)
		if err != nil {
			return err
		}
		if err := t.Fence(id, upTo); err != nil {
			return err
		}
		set := map[string]bool{}
		if snap, ok := t.Snapshot(id); ok {
			for att, h := range snap.Holders {
				if h.Epoch <= upTo {
					set[att] = true
				}
			}
		}
		// Find the holders' watchers while their sessions still exist.
		addrs, err := r.fencedWatchers(l.ioctx, set)
		if err != nil {
			return err
		}
		for att := range set {
			if err := r.cluster.removeUser(att, id); err != nil {
				return err
			}
		}
		for _, addr := range addrs {
			if err := r.cluster.blocklist(addr); err != nil {
				return err
			}
		}
		fenced = slices.Sorted(maps.Keys(set))
		rec.setTracker(t, id)
		return l.save(rec)
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, grpcError(err)
	}
	r.log.Info("fenced", "volume", id, "upToEpoch", upTo, "holders", fenced, "reason", req.GetReason())
	return &volumeruntimev1alpha1.FenceResponse{}, nil
}

// fencedWatchers returns the addresses of the image's watchers whose
// session belongs to an attachment in fenced.
func (r *Runtime) fencedWatchers(ioctx *rados.IOContext, fenced map[string]bool) ([]string, error) {
	if len(fenced) == 0 {
		return nil, nil
	}
	ws, err := r.cluster.watchers(ioctx)
	if err != nil || len(ws) == 0 {
		return nil, err
	}
	names, err := r.cluster.sessions()
	if err != nil {
		return nil, err
	}
	var addrs []string
	for _, w := range ws {
		entity, ok := names[w.Id]
		if !ok {
			r.log.Warn("a watcher has no monitor session; it is not blocklisted", "addr", w.Addr, "globalID", w.Id)
			continue
		}
		if att, ok := rbdconn.AttachmentOf(entity); ok && fenced[att] {
			addrs = append(addrs, w.Addr)
		}
	}
	return addrs, nil
}

// Unfence lifts the watermark. Deleted users stay deleted; blocklist
// entries expire on Ceph's timer.
func (r *Runtime) Unfence(ctx context.Context, req *volumeruntimev1alpha1.UnfenceRequest) (*volumeruntimev1alpha1.UnfenceResponse, error) {
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	id := req.GetVolumeId()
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
		t.Unfence(id)
		rec.setTracker(t, id)
		return l.save(rec)
	})
	if err != nil && !errors.Is(err, errNoVolume) {
		return nil, grpcError(err)
	}
	return &volumeruntimev1alpha1.UnfenceResponse{}, nil
}
