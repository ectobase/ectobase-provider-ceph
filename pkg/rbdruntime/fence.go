// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Fence revokes every holder at an epoch ≤ up_to: the tracker refuses
// them, their users are deleted and every session they have is
// blocklisted, and the image's exclusive lock is broken if one of them
// owns it (spec §3).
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
	var fenced, blocked []string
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
		// A Publish that failed after it made the user: no holder, but a
		// key.
		for att, a := range rec.Attachments {
			if a.Pending && a.Epoch <= upTo {
				set[att] = true
			}
		}
		if blocked, err = r.fence(l.ioctx, id, set); err != nil {
			return err
		}
		fenced = slices.Sorted(maps.Keys(set))
		rec.setTracker(t, id)
		if err := l.save(rec); err != nil {
			return err
		}
		if rec.Phase == phaseReady {
			r.reapImage(ctx, id, func() (string, error) { return imageID(l.ioctx) })
		}
		return nil
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.grpcError(err)
	}
	r.log.Info("fenced", "volume", id, "upToEpoch", upTo, "holders", fenced, "blocklisted", blocked, "reason", req.GetReason())
	return &volumeruntimev1alpha1.FenceResponse{}, nil
}

// fence cuts the attachments in fenced of volume id off, and returns the
// addresses it blocklisted:
//   - each attachment's user is revoked: every monitor session of it is
//     blocklisted, then the user deleted (revokeUser);
//   - every watcher of the image that is a fenced attachment's client, or
//     that has no monitor session left (a client cut off from the
//     monitors, or dead: it cannot be attributed to a live holder), is
//     blocklisted;
//   - so is the owner of the image's exclusive lock, under the same rule,
//     and its lock is broken: the next holder takes it at once instead of
//     waiting for the owner's watch to time out.
//
// With Config.FenceBlocklistsHosts, every IP blocklisted is also
// blocklisted as a whole (ip:0/0), except the provider's own.
func (r *Runtime) fence(ioctx *rados.IOContext, id string, fenced map[string]bool) ([]string, error) {
	if len(fenced) == 0 {
		return nil, nil
	}
	expire := r.cfg.BlocklistDuration
	done := map[string]bool{}
	for att := range fenced {
		addrs, err := r.cluster.revokeUser(att, id, expire)
		if err != nil {
			return nil, err
		}
		for _, a := range addrs {
			done[a] = true
		}
	}
	block := func(addr, why string) error {
		addr = bareAddr(addr)
		if done[addr] {
			return nil
		}
		r.log.Info("blocklisting a fenced client", "volume", id, "addr", addr, "why", why)
		if err := r.cluster.blocklist(addr, expire); err != nil {
			return err
		}
		done[addr] = true
		return nil
	}

	ss, err := r.cluster.sessions()
	if err != nil {
		return nil, err
	}
	entities := map[int64]string{}
	for _, s := range ss {
		entities[s.GID] = s.Entity
	}
	// cutOff reports whether the client of global id gid is to be
	// blocklisted, and why.
	cutOff := func(gid int64) (bool, string) {
		if uint64(gid) == r.cluster.self() {
			return false, ""
		}
		entity, ok := entities[gid]
		if !ok {
			return true, "no monitor session"
		}
		if att, ok := rbdconn.AttachmentOf(entity); ok && fenced[att] {
			return true, "fenced attachment " + att
		}
		return false, ""
	}

	ws, err := r.cluster.watchers(ioctx)
	if err != nil {
		return nil, err
	}
	for _, w := range ws {
		if cut, why := cutOff(w.Id); cut {
			if err := block(w.Addr, "watcher: "+why); err != nil {
				return nil, err
			}
		}
	}
	if err := r.breakFencedLock(ioctx, cutOff, block); err != nil {
		return nil, err
	}

	if r.cfg.FenceBlocklistsHosts {
		for _, addr := range slices.Sorted(maps.Keys(done)) {
			host, ok := hostEntry(addr, r.cluster.addr())
			if !ok {
				r.log.Warn("not blocklisting the provider's own host", "volume", id, "addr", addr)
				continue
			}
			if err := block(host, "the host of "+addr); err != nil {
				return nil, err
			}
		}
	}
	if err := r.cluster.blocklisted(len(done)); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(done)), nil
}

// imageLock is librbd's exclusive lock on an image's header.
const imageLock = "rbd_lock"

// breakFencedLock blocklists the owner of the image's exclusive lock and
// breaks its lock, when cutOff says so of its global id.
func (r *Runtime) breakFencedLock(ioctx *rados.IOContext, cutOff func(int64) (bool, string), block func(addr, why string) error) error {
	imageID, err := imageID(ioctx)
	if errors.Is(err, rbd.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	header := "rbd_header." + imageID
	info, err := ioctx.ListLockers(header, imageLock)
	if err != nil {
		return fmt.Errorf("listing the image's lockers: %w", err)
	}
	for i := range info.Clients {
		gid, err := strconv.ParseInt(strings.TrimPrefix(info.Clients[i], "client."), 10, 64)
		if err != nil {
			continue
		}
		cut, why := cutOff(gid)
		if !cut {
			continue
		}
		if err := block(info.Addrs[i], "lock owner: "+why); err != nil {
			return err
		}
		if ret, err := ioctx.BreakLock(header, imageLock, info.Clients[i], info.Cookies[i]); err != nil {
			return fmt.Errorf("breaking the image's lock: %w", err)
		} else if ret < 0 && ret != -int(syscall.ENOENT) {
			return fmt.Errorf("breaking the image's lock: errno %d", -ret)
		}
	}
	return nil
}

// hostEntry returns the blocklist entry of every client of addr's IP
// (ip:0/0), and false when that is self's IP, the provider's own.
func hostEntry(addr, self string) (string, bool) {
	ip := func(a string) string {
		a, _, _ = strings.Cut(a, "/")
		host, _, err := net.SplitHostPort(a)
		if err != nil {
			return ""
		}
		return host
	}
	h := ip(addr)
	if h == "" || h == ip(self) {
		return "", false
	}
	return net.JoinHostPort(h, "0") + "/0", true
}

// Unfence lifts the watermark. Deleted users stay deleted; blocklist
// entries expire after Config.BlocklistDuration.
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
		return nil, r.grpcError(err)
	}
	return &volumeruntimev1alpha1.UnfenceResponse{}, nil
}

// bareAddr strips an address's messenger type (a lock owner's address is
// "v1:ip:port/nonce", a watcher's "ip:port/nonce").
func bareAddr(addr string) string {
	for _, p := range []string{"v1:", "v2:", "any:"} {
		if a, ok := strings.CutPrefix(addr, p); ok {
			return a
		}
	}
	return addr
}
