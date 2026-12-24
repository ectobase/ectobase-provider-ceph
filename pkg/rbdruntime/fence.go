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
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Fence revokes every holder at an epoch ≤ up_to: the tracker refuses
// them, their users lose their access and every session they have is
// blocklisted, and the image's exclusive lock is broken if one of them
// owns it (spec §3). A user stays, without access to any data, until its host says
// that it let go, or an operator releases the fence: a host that comes back needs
// it to learn that it is excluded (rbdconn.ExcludedCaps). The entries exclude it,
// never the caps. A lost host's addresses (host_addresses) are
// blocklisted first, as ranges: every client there is cut off
// (fenceHosts). Nothing else cuts a holder off, but for an incident
// (revokeUnused).
//
// Every entry it adds is a fence obligation (obligations.go): recorded
// durably before it is added, added until 2106, and checked listed
// so before Fence answers. A krbd client has no blocklist latch, and
// writes again once its entry is gone; so the entries stay until an
// operator releases them on evidence (ReleaseFence), whatever Unfence,
// DeleteVolume or a restart do, or the host says that the client is gone
// (releaseClients). A Fence that cannot record or
// establish an entry fails: never does it answer OK for an exclusion
// that may lapse.
//
// Fenced means in effect. The watermark is recorded once the clients are cut
// off and their entries read back, so a Fence that dies before leaves the holder
// one, and every later one RELEASE_REQUIRED. Only the proof that a lost host is
// excluded comes after it: until then HostPending, in the same write, keeps
// everybody else from write access (fencesInEffect).
//
// The volume's record judges the call first (subject.Record.Fence): one that it
// refuses, or that changes nothing, cuts nothing off, host_addresses included.
// With host_exclusion_required the answer waits for the proof that the lost host
// is excluded (hostexclusion.go); everything else is durable by then.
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
	var fenced, blocked, ranges []string
	err := r.store.withLock(ctx, id, func(l *locked) error {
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
		before := rec.Tracker
		if ref := req.GetDelegation(); ref != nil {
			if err := r.checkFenceLimit(ref.GetCellUid(), id, req.GetReason(), upTo, before.FencedUpTo >= upTo, req.GetHostAddresses()); err != nil {
				return err
			}
		}
		b := r.newFenceBatch(ctx, rec, id, req.GetReason(), upTo)
		set := holdersUpTo(rc.State(), upTo)
		known, err := r.knownClients(rec, id, set)
		if err != nil {
			return err
		}
		// First, at once, what is known now: the clients seen, and every client at a
		// lost host's addresses, whatever it holds (fenceHosts).
		var refused []refusal
		if ranges, refused, err = r.fenceHosts(b, req.GetHostAddresses(), known); err != nil {
			return err
		}
		if blocked, err = r.cutOff(b, l, rec, set); err != nil {
			return err
		}
		fenced = slices.Sorted(maps.Keys(set))
		// Pending until proved, in the same write: whatever happens next, the
		// call repeated asks for the proof again.
		var hosts []string
		if req.GetHostExclusionRequired() {
			hosts = hostCandidates(rec, before, set, upTo)
		}
		rec.settleHosts(upTo, hosts)
		rec.setSubject(rc)
		if err := l.save(rec); err != nil {
			return err
		}
		if rec.Phase == phaseReady {
			r.reapImage(ctx, id, func() (string, error) { return imageID(l.ioctx) })
		}
		if err := faults.Hit("rbdruntime.fence.recorded"); err != nil {
			return err
		}
		if !req.GetHostExclusionRequired() {
			return nil
		}
		if err := r.excludeHosts(b, rec, hosts, refused); err != nil {
			return err
		}
		if len(hosts) == 0 {
			return nil
		}
		rec.settleHosts(upTo, nil)
		return l.save(rec)
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.answer("Fence", id, req.GetDelegation(), err)
	}
	r.log.Info("fenced", "volume", id, "upToEpoch", upTo, "holders", fenced, "blocklisted", blocked, "hostRanges", ranges, "reason", req.GetReason())
	return &volumeruntimev1alpha1.FenceResponse{}, nil
}

// knownClients returns the clients of the attachments in set of volume id: those on
// record, and those with a monitor session, which it adds. A Fence blocklists them
// in one pass, before it looks for more (fence).
func (r *Runtime) knownClients(rec *record, id string, set map[string]bool) ([]exclusion, error) {
	users := map[string]*attachment{}
	for att := range set {
		a := rec.Attachments[att]
		if a == nil || a.Serial == 0 || !a.authorized() {
			continue
		}
		_, on, err := r.cluster.userOn(a.entity(att), id)
		if err != nil {
			return nil, err
		}
		if on {
			users[a.entity(att)] = a
		}
	}
	if len(users) > 0 {
		ss, err := r.cluster.sessions()
		if err != nil {
			return nil, err
		}
		for _, s := range ss {
			if a := users[s.Entity]; a != nil {
				a.Clients = mergeAddrs(a.Clients, s.Addrs)
			}
		}
	}
	var known []exclusion
	for att := range set {
		if a := rec.Attachments[att]; a != nil && a.Serial > 0 {
			for _, addr := range a.Clients {
				known = append(known, exclusion{holder: attachmentHolder(att), addr: addr})
			}
		}
	}
	return known, nil
}

// cutOff cuts the attachments in set off (fence), verifies every entry of b, and
// records in rec, which the caller saves, that they are cut off.
func (r *Runtime) cutOff(b *fenceBatch, l *locked, rec *record, set map[string]bool) ([]string, error) {
	blocked, err := r.fence(b, l.ioctx, rec, set)
	if err != nil {
		return nil, err
	}
	if err := b.establish(); err != nil {
		return nil, err
	}
	for att := range set {
		if a := rec.Attachments[att]; a != nil {
			a.cutOff()
		}
	}
	return blocked, nil
}

// fence cuts the attachments in fenced of volume id off, and returns the
// addresses it blocklisted, each a fence obligation of batch b (b.add):
//   - each attachment's user is revoked: every monitor session of it is
//     blocklisted, and its access ended in between (revokeUser); so is every other
//     client seen with the attachment's credential (attachment.Clients);
//   - every watcher of the image that is a fenced attachment's client, or
//     that has no monitor session (a client cut off from the monitors, or
//     dead: it cannot be attributed to a live holder), is blocklisted;
//   - so is the owner of the image's exclusive lock, under the same rule,
//     and its lock is broken: the next holder takes it at once instead of
//     waiting for the owner's watch to time out.
//
// A watcher or lock owner without a session may also be a live holder
// between monitors (a monitor failover: it hunts for a new one), whose
// entity cannot be known without its session. So it is judged again after
// Config.FenceSessionGrace, from the sessions read anew: one that has a
// session by then is blocklisted only if it is a fenced attachment's.
//
// With Config.FenceBlocklistsHosts, every IP blocklisted is also
// blocklisted as a whole (ip:0/0), except the provider host's and the Ceph
// daemons' (protectedIPs).
func (r *Runtime) fence(b *fenceBatch, ioctx *rados.IOContext, rec *record, fenced map[string]bool) ([]string, error) {
	if len(fenced) == 0 {
		return nil, nil
	}
	id := b.volume
	done := map[string]bool{}
	for att := range fenced {
		a := rec.Attachments[att]
		if a == nil || a.Serial == 0 {
			// Never authorized: it has no user, nor a client.
			continue
		}
		addrs, err := r.revokeUsers(att, a, b, func(entity string) error {
			image, err := imageID(ioctx)
			if errors.Is(err, rbd.ErrNotFound) {
				return r.cluster.deleteUser(entity)
			}
			if err != nil {
				return err
			}
			return r.cluster.exclude(entity, id, image, a.Binding.Networks)
		})
		if err != nil {
			return nil, err
		}
		for _, addr := range addrs {
			done[bareAddr(addr)] = true
		}
		// The rest of them are blocklisted: knownClients.
		a.Clients = mergeAddrs(a.Clients, addrs)
		for _, addr := range a.Clients {
			done[addr] = true
		}
	}
	r.sessionCache.forget()
	var late []exclusion
	block := func(addr, holder, why string) {
		if addr = bareAddr(addr); done[addr] {
			return
		}
		r.log.Info("blocklisting a fenced client", "volume", id, "addr", addr, "why", why)
		late = append(late, exclusion{holder: holder, addr: addr})
		done[addr] = true
	}
	added := func() error {
		defer func() { late = nil }()
		return errors.Join(b.addAll(late)...)
	}

	// The image's watchers and lock owners, by global id.
	var clients []imageClient
	ws, err := r.cluster.watchers(ioctx)
	if err != nil {
		return nil, err
	}
	for _, w := range ws {
		clients = append(clients, imageClient{gid: w.Id, addr: w.Addr, what: "watcher"})
	}
	header, lockers, err := imageLockers(ioctx)
	if err != nil {
		return nil, err
	}
	clients = append(clients, lockers...)

	self := r.cluster.self()
	var cut []imageClient
	var unknown []imageClient
	judge := func(entities map[int64]string, cs []imageClient, last bool) {
		for _, c := range cs {
			if uint64(c.gid) == self {
				continue
			}
			entity, ok := entities[c.gid]
			switch {
			case !ok && last:
				c.why, c.holder = "no monitor session", clientHolder(c.gid)
				cut = append(cut, c)
			case !ok:
				unknown = append(unknown, c)
			default:
				if att, ok := rbdconn.AttachmentOf(entity); ok && fenced[att] {
					c.why, c.holder = "fenced attachment "+att, attachmentHolder(att)
					cut = append(cut, c)
				}
			}
		}
	}
	entities, err := r.sessionEntities()
	if err != nil {
		return nil, err
	}
	judge(entities, clients, false)
	if len(unknown) > 0 {
		r.log.Info("a client of the image has no monitor session; judging it again after the grace", "volume", id, "clients", len(unknown), "grace", r.cfg.FenceSessionGrace)
		time.Sleep(r.cfg.FenceSessionGrace)
		if entities, err = r.sessionEntities(); err != nil {
			return nil, err
		}
		again := unknown
		unknown = nil
		judge(entities, again, true)
	}
	for _, c := range cut {
		block(c.addr, c.holder, c.what+": "+c.why)
	}
	if err := added(); err != nil {
		return nil, err
	}
	for _, c := range cut {
		if att, ok := strings.CutPrefix(c.holder, attachmentHolder("")); ok {
			a := rec.Attachments[att]
			a.Clients = mergeAddrs(a.Clients, []string{c.addr})
		}
		if c.cookie == "" {
			continue
		}
		if err := breakLock(ioctx, header, c); err != nil {
			return nil, err
		}
	}

	if r.cfg.FenceBlocklistsHosts && len(done) > 0 {
		protected, err := r.cluster.protectedIPs()
		if err != nil {
			return nil, err
		}
		for _, addr := range slices.Sorted(maps.Keys(done)) {
			host, ok := hostEntry(addr, protected)
			if !ok {
				r.log.Warn("not blocklisting the host of a fenced client: it is the provider's host or a Ceph daemon's", "volume", id, "addr", addr)
				continue
			}
			ip, _ := addrIP(addr)
			block(host, hostHolder(ip), "the host of "+addr)
		}
		if err := added(); err != nil {
			return nil, err
		}
	}
	if err := r.cluster.blocklisted(len(done)); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(done)), nil
}

// imageClient is a watcher or a lock owner of the image.
type imageClient struct {
	gid  int64
	addr string
	what string
	why  string
	// holder is the fence obligation it is cut off for (fenceRef).
	holder string
	// locker and cookie name a lock owner's lock.
	locker, cookie string
}

// name is the client's RADOS name, client.<gid>.
func (c imageClient) name() string { return "client." + strconv.FormatInt(c.gid, 10) }

// sessionEntities maps the global id of every monitor session's client to
// its entity.
func (r *Runtime) sessionEntities() (map[int64]string, error) {
	ss, err := r.cluster.sessions()
	if err != nil {
		return nil, err
	}
	entities := map[int64]string{}
	for _, s := range ss {
		entities[s.GID] = s.Entity
	}
	return entities, nil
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

// hostEntry returns the blocklist entry of every client of addr's IP
// (ip:0/0), and false when that IP is protected (protectedIPs: the
// provider host's or a Ceph daemon's) or addr does not parse.
func hostEntry(addr string, protected []netip.Addr) (string, bool) {
	ip, err := addrIP(addr)
	if err != nil || slices.Contains(protected, ip) {
		return "", false
	}
	return netip.AddrPortFrom(ip, 0).String() + "/0", true
}

// Unfence ends nothing here: a fence obligation stands until an operator
// releases it on evidence (ReleaseFence), and the watermark is never lowered.
// The volume's record still judges whose call it is.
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
		if l.rec == nil {
			return errNoVolume
		}
		rc, err := l.rec.subject(id)
		if err != nil {
			return err
		}
		_, err = rc.Unfence(req)
		return err
	})
	if errors.Is(err, errNoVolume) {
		if req.GetDelegation() == nil {
			return &volumeruntimev1alpha1.UnfenceResponse{}, nil
		}
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.answer("Unfence", id, req.GetDelegation(), err)
	}
	return &volumeruntimev1alpha1.UnfenceResponse{}, nil
}

// bareAddr strips an address's messenger type (rbdconn.BareAddr).
func bareAddr(addr string) string { return rbdconn.BareAddr(addr) }
