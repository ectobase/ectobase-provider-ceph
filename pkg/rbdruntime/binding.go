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
	"sync"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/internal/grant"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Host bindings (M4). Publish gives no access: an attachment gets a cephx
// user only from AuthorizeHost, for the one host incarnation its cell
// committed it to. The credential is the user's name and key, unique per
// attachment and binding, its caps good only from the host's addresses.
//
// The attachment's record holds its newest binding, and what may still
// work of the credentials before:
//
//   - revoking: a credential of an earlier binding (or of this one: its
//     user vanished) may still work. No new one is issued;
//   - revoked: no credential that anyone was given works. The attachment's
//     current user (attachment.Serial) may exist all the same, made by a
//     call that died before it answered: nobody has its key;
//   - issued: the current user's credential was, or is about to be,
//     answered. It counts as used from here on.
//
// AuthorizeHost of a newer binding goes through them in this order, each
// step saved before the next, so a call that dies anywhere is finished by
// the next one:
//
//  1. the binding is recorded, revoking if a credential was issued before.
//     From here on an earlier binding_revision is stale, so a delayed
//     request for it restores nothing, even if the binding is refused now
//     for an incident, a fence of its host or a missing address;
//  2. the earlier credential's user is deleted, and every client of it is
//     cut off (exclude), verified on the OSD blocklist; then revoked;
//  3. the serial of a user of its own is recorded (attachment.Serial): a
//     user that comes to exist is always one the record names;
//  4. the user is made, under the fence integrity check of every grant
//     (admission.go);
//  5. issued is recorded, and only then the credential answered.
//
// The users' names are never reused, not even for the same binding after a
// Fence or an incident: the monitors give a client that renews its tickets
// the caps of the user with its name, so a user made anew under an old
// name would let the old credential's clients live on.
//
// Every record write asserts the version the call read (locked.save): a
// call that lost its lock can neither record a binding nor answer.

// bindingState is how far a binding's authorization is.
type bindingState string

const (
	bindingRevoking bindingState = "revoking"
	bindingRevoked  bindingState = "revoked"
	bindingIssued   bindingState = "issued"
)

// binding is an attachment's newest host binding.
type binding struct {
	Revision     int64  `json:"revision"`
	HostName     string `json:"hostName"`
	HostUID      string `json:"hostUID"`
	CellUID      string `json:"cellUID"`
	InstanceUID  string `json:"instanceUID"`
	MachineEpoch int64  `json:"machineEpoch"`
	ReadOnly     bool   `json:"readOnly,omitempty"`
	// Networks are the host's addresses the user's caps name, as /32s and
	// /128s, sorted. They are no part of the binding's identity.
	Networks []string     `json:"networks"`
	State    bindingState `json:"state"`
}

// same reports whether b and o are the same binding: the addresses are no
// part of it, and the state is the provider's.
func (b *binding) same(o *binding) bool {
	x, y := *b, *o
	x.Networks, y.Networks, x.State, y.State = nil, nil, "", ""
	return x.Revision == y.Revision && x.HostName == y.HostName && x.HostUID == y.HostUID && x.CellUID == y.CellUID &&
		x.InstanceUID == y.InstanceUID && x.MachineEpoch == y.MachineEpoch && x.ReadOnly == y.ReadOnly
}

// newBinding is the binding a request names, checked.
func newBinding(req *volumeruntimev1alpha1.AuthorizeHostRequest) (*binding, error) {
	b := &binding{
		Revision: req.GetBindingRevision(), HostName: req.GetHost().GetName(), HostUID: req.GetHost().GetUid(),
		CellUID: req.GetCellUid(), InstanceUID: req.GetInstanceUid(), MachineEpoch: req.GetMachineEpoch(), ReadOnly: req.GetReadOnly(),
	}
	if err := validHost(b.HostName, b.HostUID); err != nil {
		return nil, err
	}
	if b.CellUID == "" || b.InstanceUID == "" || b.MachineEpoch < 1 || b.Revision < 1 {
		return nil, status.Error(codes.InvalidArgument, "AuthorizeHost needs a cell_uid, an instance_uid, a machine_epoch and a binding_revision")
	}
	return b, nil
}

func validHost(name, uid string) error {
	if name == "" || uid == "" {
		return status.Error(codes.InvalidArgument, "a host-scoped request names its host incarnation: a name and a UID")
	}
	return nil
}

func refuse(reason, format string, args ...any) error {
	return eristatus.New(codes.FailedPrecondition, reason, format, args...)
}

// hostNetworks are the addresses of a host a credential is scoped to: each
// single IP, in a storage network when Config.StorageCIDRs names them. The
// others are logged and left out.
func (r *Runtime) hostNetworks(addrs []string) []string {
	nets, refused := hostRanges(addrs, hostGuard{storage: r.cfg.StorageCIDRs})
	for _, ref := range refused {
		r.log.Warn("not authorizing a host's address", "addr", ref.addr, "why", ref.why)
	}
	slices.Sort(nets)
	return nets
}

// AuthorizeHost permits a published attachment on the one host its binding
// names, and answers the credential for it (see the top of this file; the
// answers: volumeruntime.proto). A repeat of the recorded binding runs the
// checks again and answers the same credential, also from a restarted
// provider; it writes nothing, unless a client of the credential shows up
// that the record does not know yet.
//
// Only a refusal that was decided is one: while Ceph cannot be reached the
// call is Unavailable, which leaves an authorization given before as it is.
func (r *Runtime) AuthorizeHost(ctx context.Context, req *volumeruntimev1alpha1.AuthorizeHostRequest) (*volumeruntimev1alpha1.AuthorizeHostResponse, error) {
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
	want, err := newBinding(req)
	if err != nil {
		return nil, err
	}
	want.Networks = r.hostNetworks(req.GetAddresses())
	var credential []byte
	err = r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		rc, err := rec.subject(id)
		if err != nil {
			return err
		}
		if err := rc.Authorize(req); err != nil {
			return err
		}
		a := rec.Attachments[att]
		if a == nil || a.Released {
			return status.Errorf(codes.NotFound, "attachment %s of volume %s is not published", att, id)
		}
		newer := a.Binding == nil || want.Revision > a.Binding.Revision
		switch {
		case newer:
		case want.Revision < a.Binding.Revision:
			return refuse(eristatus.ReasonStaleBindingRevision, "attachment %s is bound at revision %d, not %d", att, a.Binding.Revision, want.Revision)
		case !a.Binding.same(want):
			return refuse(eristatus.ReasonBindingRevisionConflict, "attachment %s has another binding at revision %d", att, want.Revision)
		}
		if a.ReadOnly != want.ReadOnly {
			return eristatus.Conflict("attachment %s is published with read_only=%v", att, a.ReadOnly)
		}
		if held := rc.State().Holders[att].Mode; held != mode {
			return eristatus.ModeConflict("attachment %s is held as %v", att, held)
		}
		issued := !newer && a.Binding.State == bindingIssued
		if h := rec.Handoff; h.unfinished() && h.involves(att) && (h.Target != att || issued) {
			// handoff.go: a Promote again finishes it. An old attachment
			// authorized again would get a client that no fence entry cuts
			// off. A newer binding of the target is taken, and its repeats
			// until it has its credential: the Promote that finishes the
			// handoff names it.
			return status.Errorf(codes.Unavailable, "a writer handoff of volume %s to attachment %s is in progress (%s): its Promote finishes it; attachment %s waits", id, h.Target, h.Step, att)
		}
		if slices.Contains(rec.StaleHosts, staleHost(want.CellUID, want.HostUID)) {
			return refuse(eristatus.ReasonStaleHostIncarnation, "host %s (%s) was replaced by a later incarnation", want.HostName, want.HostUID)
		}
		if ref := req.GetDelegation(); ref != nil && newer && a.authorized() {
			// Each rebind excludes the clients of the credential before.
			if err := r.checkObligationLimit(ref.GetCellUid()); err != nil {
				return err
			}
		}
		if newer {
			// Before the checks below: a delayed request for an earlier
			// binding is stale from here on, also if this one is refused.
			// That revokes nothing yet: a workload of the earlier binding
			// runs on until this one gets its credential.
			if err := r.recordBinding(l, rec, a, want); err != nil {
				return err
			}
		}
		if len(want.Networks) == 0 {
			if issued {
				// Not decided against the authorization it has.
				return callerOwn{status.Errorf(codes.Unavailable, "host %s reports no storage address (yet)", want.HostName)}
			}
			return callerOwn{refuse(eristatus.ReasonProviderNotReady, "host %s reports no storage address a credential can be scoped to", want.HostName)}
		}
		if err := r.checkAdmission("AuthorizeHost", id, want.Networks); err != nil {
			return err
		}
		credential, err = r.authorize(ctx, l, rec, id, att, want.Networks)
		return err
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "attachment %s of volume %s is not published: no such volume", att, id)
	}
	if err != nil {
		return nil, r.answer("AuthorizeHost", id, req.GetDelegation(), err)
	}
	return &volumeruntimev1alpha1.AuthorizeHostResponse{Credential: credential}, nil
}

// recordBinding records want as a's newest binding (step 1). An earlier
// incarnation of its host that the attachment was bound to is stale from
// now on, for every attachment of the volume. Only one attachment's
// binding revisions order two incarnations: which of two attachments'
// requests was sent first, nobody can tell.
func (r *Runtime) recordBinding(l *locked, rec *record, a *attachment, want *binding) error {
	next, prev := *want, a.Binding
	next.State = bindingRevoked
	if prev != nil {
		if prev.State != bindingRevoked {
			next.State = bindingRevoking
		}
	}
	host := want.CellUID + "/" + want.HostName
	if uid := a.Hosts[host]; uid != "" && uid != want.HostUID && !slices.Contains(rec.StaleHosts, staleHost(want.CellUID, uid)) {
		rec.StaleHosts = append(rec.StaleHosts, staleHost(want.CellUID, uid))
	}
	if a.Hosts == nil {
		a.Hosts = map[string]string{}
	}
	a.Hosts[host] = want.HostUID
	a.Binding = &next
	if err := l.save(rec); err != nil {
		return err
	}
	return faults.Hit("rbdruntime.authorize.recorded")
}

// staleHost is a host incarnation of a cell in record.StaleHosts.
func staleHost(cell, uid string) string { return cell + "/" + uid }

// authorize brings the recorded binding of attachment att to issued (steps
// 2 to 5) and returns its credential.
func (r *Runtime) authorize(ctx context.Context, l *locked, rec *record, id, att string, networks []string) ([]byte, error) {
	a := rec.Attachments[att]
	b := a.Binding
	imageID, err := r.checkImage(l.ioctx, id, rec)
	if err != nil {
		return nil, err
	}
	save := func(point string) error {
		if err := l.save(rec); err != nil {
			return err
		}
		return faults.Hit("rbdruntime.authorize." + point)
	}
	credential := func(key string) []byte {
		return rbdconn.Connection{User: rbdconn.User(att, a.Serial), Key: key}.Credential()
	}
	if err := faults.Hit("rbdruntime.authorize.read"); err != nil {
		return nil, err
	}
	if b.State == bindingIssued {
		exists, _, err := r.cluster.userOn(a.entity(att), id)
		if err != nil {
			return nil, err
		}
		if exists {
			key, err := r.reissue(ctx, l, rec, id, att, imageID, networks)
			if err != nil {
				return nil, err
			}
			return credential(key), r.noteClients(l, rec, att)
		}
		// Its user is gone, though the provider recorded no revocation: one
		// cut short, or somebody else's. Its clients may still run.
		b.State = bindingRevoking
		if err := save("vanished"); err != nil {
			return nil, err
		}
	}
	if b.State == bindingRevoking {
		if err := r.revokeBinding(ctx, l, rec, id, att); err != nil {
			r.recoverFrom(err)
			return nil, refuse(eristatus.ReasonPreviousBindingNotRevoked, "the credential of attachment %s's earlier binding is not revoked yet: %v", att, err)
		}
		b.State = bindingRevoked
		if err := save("revoked"); err != nil {
			return nil, err
		}
	}

	// A user of the current serial was made by a call that died before it
	// answered: nobody has its key, and it goes. Its name may also be the
	// user of an attachment of that id on another volume: left alone.
	if a.Serial > 0 {
		batch := r.newFenceBatch(ctx, rec, id, reasonRebind, a.Epoch)
		if _, err := r.revokeUsers(att, a, batch); err != nil {
			return nil, r.notReady(err)
		}
		if err := batch.establish(); err != nil {
			return nil, r.notReady(err)
		}
	}
	a.Serial++
	b.Networks = networks
	a.grantNetworks(networks)
	if err := save("numbered"); err != nil {
		return nil, err
	}
	if r.beforeGrant != nil {
		if err := r.beforeGrant(); err != nil {
			return nil, err
		}
	}
	// A user that is not issued goes at once, best effort: nobody has its key.
	// Else the next revocation finds it (revokeUsers).
	drop := func() {
		batch := r.newFenceBatch(ctx, rec, id, reasonRebind, a.Epoch)
		if _, err := r.cluster.revokeUser(att, a.Serial, id, batch.addHolder(attachmentHolder(att))); err != nil {
			r.log.Warn("deleting a user that was not issued", "volume", id, "attachment", att, "user", rbdconn.User(att, a.Serial), "error", err)
		}
	}
	var key string
	err = r.grantUnderFenceIntegrity(ctx, access{verb: "AuthorizeHost", volume: id, networks: b.Networks, undo: drop, grant: func() error {
		// A read-write MIGRATION_TARGET's user may only read until its
		// handoff (handoff.go).
		var err error
		key, err = r.cluster.ensureEntity(a.entity(att), id, imageID, b.Networks, a.readOnlyCaps(), r.cfg.AttachmentKeyType)
		return err
	}})
	switch {
	case errors.Is(err, errCapsConflict):
		return nil, eristatus.Conflict("attachment %s has a credential elsewhere: %v", att, err)
	case errors.Is(err, errKeyTypeRefused):
		return nil, refuse(eristatus.ReasonProviderNotReady, "authorizing %s: %v; %s", att, err, keyTypeHint(r.cfg.AttachmentKeyType))
	case err != nil:
		return nil, r.notReady(err)
	}
	if err := faults.Hit("rbdruntime.authorize.created"); err != nil {
		return nil, err
	}
	b.State = bindingIssued
	if err := save("issued"); err != nil {
		// No other call issues this serial: had one taken the lock over, it
		// went on to the next.
		drop()
		return nil, err
	}
	r.sessionCache.forget()
	r.log.Info("authorized the host", "volume", id, "attachment", att, "revision", b.Revision, "host", b.HostName, "hostUID", b.HostUID, "networks", b.Networks, "user", rbdconn.User(att, a.Serial))
	return credential(key), nil
}

// notReady answers a failure to issue a credential that has no reason of
// its own with PROVIDER_NOT_READY: the binding has none, and the caller
// asks again.
func (r *Runtime) notReady(err error) error {
	if errors.Is(err, errAccessRefused) || errors.Is(err, errFenceNotKept) {
		return err
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	r.recoverFrom(err)
	return refuse(eristatus.ReasonProviderNotReady, "issuing the credential: %v", err)
}

// reissue returns the key of attachment att's issued user, its caps scoped
// to networks: the host's addresses may have changed since. It never makes
// a user: one deleted meanwhile fails it, and the next call sees it gone.
func (r *Runtime) reissue(ctx context.Context, l *locked, rec *record, id, att, imageID string, networks []string) (string, error) {
	a := rec.Attachments[att]
	entity := a.entity(att)
	if !slices.Equal(a.Binding.Networks, networks) {
		// Recorded first: the caps follow the record, whatever dies.
		r.log.Info("the authorized host's addresses changed", "volume", id, "attachment", att, "from", a.Binding.Networks, "to", networks)
		a.Binding.Networks = networks
		a.grantNetworks(networks)
		if err := l.save(rec); err != nil {
			return "", err
		}
	}
	u, err := r.cluster.user(entity)
	if err != nil {
		return "", err
	}
	if u == nil || u.key == "" {
		return "", fmt.Errorf("the user %s vanished", entity)
	}
	if !rbdconn.CapsOn(u.caps["osd"], r.cfg.Pool, id) {
		return "", eristatus.Conflict("attachment %s has a credential elsewhere", att)
	}
	mon, osd := rbdconn.Caps(r.cfg.Pool, id, ImageName, imageID, networks, a.readOnlyCaps())
	if u.caps["mon"] == mon && u.caps["osd"] == osd {
		return u.key, nil
	}
	// New caps are new access.
	return u.key, r.grantUnderFenceIntegrity(ctx, access{verb: "AuthorizeHost", volume: id, networks: networks,
		grant: func() error { return r.cluster.setCaps(entity, id, imageID, networks, a.readOnlyCaps()) },
		undo:  func() { r.restoreCaps(entity, u.caps) },
	})
}

// restoreCaps puts the caps of entity back to those it had before a grant that
// was refused, best effort: a ticket issued meanwhile keeps the wider ones until
// it expires, and the caller has no answer to act on.
func (r *Runtime) restoreCaps(entity string, caps map[string]string) {
	if _, err := r.cluster.mon(map[string]any{"prefix": "auth caps", "entity": entity, "caps": []string{"mon", caps["mon"], "osd", caps["osd"]}}); err != nil {
		r.log.Warn("putting a user's caps back after a refused grant", "user", entity, "error", err)
	}
}

// noteClients records the client instances that have a monitor session as
// attachment att's user, once each: a client seen once is excluded with the
// credential, even if it has no session, watch or lock by then (a host cut
// off, whose tickets still work). It is best effort: a session read that
// fails is left to the next repeat.
func (r *Runtime) noteClients(l *locked, rec *record, att string) error {
	a := rec.Attachments[att]
	ss, err := r.sessionCache.get(r.cluster.sessions)
	if err != nil {
		r.recoverFrom(err)
		r.log.Warn("reading the sessions of the authorized clients; the next AuthorizeHost reads them again", "attachment", att, "error", err)
		return nil
	}
	clients := a.Clients
	for _, s := range ss {
		if s.Entity == a.entity(att) {
			clients = mergeAddrs(clients, s.Addrs)
		}
	}
	if len(clients) == len(a.Clients) {
		return nil
	}
	a.Clients = clients
	return l.save(rec)
}

// sessionCache shares one read of the monitors' sessions between the
// repeated AuthorizeHosts of every attachment (each comes at every resync).
type sessionCache struct {
	mu sync.Mutex
	at time.Time
	ss []monSession
	// maxAge is how old a read may be served; sessionsMaxAge.
	maxAge time.Duration
}

const sessionsMaxAge = 5 * time.Second

func (c *sessionCache) get(read func() ([]monSession, error)) ([]monSession, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.at.IsZero() && time.Since(c.at) < c.maxAge {
		return c.ss, nil
	}
	at := time.Now()
	ss, err := read()
	if err != nil {
		return nil, err
	}
	c.ss, c.at = ss, at
	return ss, nil
}

// forget drops the read: the sessions of a user changed.
func (c *sessionCache) forget() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = time.Time{}
}

// The reasons of the fence obligations a revoked credential leaves.
const (
	reasonRebind   = "Rebind"
	reasonIncident = "IntegrityIncident"
)

// errAmbiguousClient: a client of the image has no monitor session, so
// nobody can tell whose it is, and another attachment of the volume has a
// credential too.
var errAmbiguousClient = errors.New("a client of the image has no monitor session to tell whose it is")

// revokeBinding is step 2: the credential attachment att was given is
// revoked, and its clients excluded.
func (r *Runtime) revokeBinding(ctx context.Context, l *locked, rec *record, id, att string) error {
	if r.revoking != nil {
		if err := r.revoking(att); err != nil {
			return err
		}
	}
	return r.exclude(ctx, l, rec, id, att, reasonRebind, excluding{})
}

// revokeUsers revokes the cephx users of attachment att, 1 to a.Serial
// (revokeUser). The last is the one a credential was given of; an earlier
// one exists only if a call made it after it lost the volume's lock: nobody
// has its key. Once the revocation is recorded as done (not authorized),
// the clients are cut off and are not looked for again: a deleted user's
// monitor session may outlast it, and must not be fenced anew after its
// obligation was released.
func (r *Runtime) revokeUsers(att string, a *attachment, b *fenceBatch) ([]string, error) {
	ns, holder := b.volume, attachmentHolder(att)
	var cut []string
	for s := int64(1); s <= a.Serial; s++ {
		if s < a.Serial || !a.authorized() {
			if exists, on, err := r.cluster.userOn("client."+rbdconn.User(att, s), ns); err != nil {
				return nil, err
			} else if !exists || !on {
				continue
			}
		}
		addrs, err := r.cluster.revokeUser(att, s, ns, b.addHolder(holder))
		if err != nil {
			return nil, err
		}
		cut = append(cut, addrs...)
	}
	return cut, nil
}

// excluding is how exclude treats the clients it cannot be sure of.
type excluding struct{ lenient, holderReleased bool }

// exclude revokes attachment att's credential and cuts every client of it
// off, and returns once that is verified; the caller saves the record. A
// client is
//   - one with a monitor session as the attachment's user;
//   - a watcher or lock owner of the image that such a session, or
//     attachment.Clients, names; or that no session names while no other
//     attachment has a credential;
//   - one in attachment.Clients that shows no sign of life: unmapped, or on
//     a host that is cut off.
//
// Each is a fence obligation until 2106, for it may be a running kernel
// client (obligations.go), and its lock is broken once its entry is
// verified, so the next holder does not wait for it. The exception is the
// last while holderReleased: the cell confirmed that the holder unstaged
// the volume, so the client is gone, and is blocklisted only for as long as
// its tickets could last (blocklistExpiry).
//
// lenient: a watcher or lock owner that may be the attachment's or another's
// is logged and left alone; else it fails the call (errAmbiguousClient)
// after Config.FenceSessionGrace.
//
// What it cannot see is a client that had no session at any repeat of
// AuthorizeHost, and has none, no watch and no lock now: its tickets work,
// from the host's addresses, until they expire (docs/operations.md).
func (r *Runtime) exclude(ctx context.Context, l *locked, rec *record, id, att, reason string, how excluding) error {
	a := rec.Attachments[att]
	b := r.newFenceBatch(ctx, rec, id, reason, 0)
	if reason == reasonRebind {
		b.upTo = a.Epoch
	}
	add := b.addHolder(attachmentHolder(att))
	cut, err := r.revokeUsers(att, a, b)
	if err != nil {
		return err
	}
	if !a.authorized() {
		// Cut off before, and nobody had the key of a user deleted now.
		return b.establish()
	}
	if err := faults.Hit("rbdruntime.exclude.user"); err != nil {
		return err
	}
	known := map[string]bool{}
	for _, c := range mergeAddrs(a.Clients, cut) {
		known[c] = true
	}
	header, clients, err := r.cluster.imageClients(l.ioctx)
	if err != nil {
		return err
	}
	shared := rec.othersAuthorized(att)
	listed, err := r.cluster.blocklistEntries()
	if err != nil {
		return err
	}
	// mine are the attachment's; dead those cut off until 2106 already, by
	// whatever call (one of this that died, say).
	var mine, dead, unknown []imageClient
	judge := func(cs []imageClient) error {
		unknown = nil
		entities, err := r.sessionEntities()
		if err != nil {
			return err
		}
		for _, c := range cs {
			addr, err := canonAddr(c.addr)
			if err != nil {
				return err
			}
			entity, session := entities[c.gid]
			switch {
			case known[addr] || a.owned(att, entity):
				mine = append(mine, c)
			case !session && untilCephLatest(listed["addr "+addr]):
				dead = append(dead, c)
			case !session && !shared:
				mine = append(mine, c)
			case !session:
				unknown = append(unknown, c)
			}
		}
		return nil
	}
	if err := judge(clients); err != nil {
		return err
	}
	if len(unknown) > 0 && !how.lenient {
		time.Sleep(r.cfg.FenceSessionGrace)
		if err := judge(unknown); err != nil {
			return err
		}
	}
	if len(unknown) > 0 {
		if !how.lenient {
			return fmt.Errorf("%w, though another attachment of the volume has a credential: %s %s at %s", errAmbiguousClient, unknown[0].what, unknown[0].name(), unknown[0].addr)
		}
		r.log.Warn("a client of the image has no monitor session to tell whose it is; left alone: another attachment of the volume has a credential", "volume", id, "attachment", att, "client", unknown[0].name(), "addr", unknown[0].addr)
	}
	for _, c := range mine {
		r.log.Info("blocklisting a client of a revoked credential", "volume", id, "attachment", att, "client", c.name(), "addr", c.addr, "what", c.what, "reason", reason)
		if err := add(bareAddr(c.addr)); err != nil {
			return err
		}
	}
	var gone []string
	for _, c := range a.Clients {
		switch {
		case b.keys["addr "+c]:
		case how.holderReleased:
			gone = append(gone, c)
		default:
			if err := add(c); err != nil {
				return err
			}
		}
	}
	if err := b.establish(); err != nil {
		return err
	}
	for _, c := range gone {
		exp, err := r.cluster.blocklistExpiry()
		if err != nil {
			return err
		}
		if err := r.cluster.blocklist(c, exp.Expire); err != nil {
			return err
		}
	}
	if err := r.cluster.blocklisted(len(b.keys) + len(gone)); err != nil {
		return err
	}
	if err := faults.Hit("rbdruntime.exclude.cut"); err != nil {
		return err
	}
	for _, c := range slices.Concat(mine, dead) {
		if c.cookie == "" {
			continue
		}
		if err := breakLock(l.ioctx, header, c); err != nil {
			return err
		}
		r.log.Info("broke the exclusive lock of a client cut off", "volume", id, "attachment", att, "owner", c.locker, "addr", c.addr)
	}
	a.Clients = nil
	r.sessionCache.forget()
	return nil
}

// othersAuthorized reports whether an attachment other than att may have a
// working credential.
func (r *record) othersAuthorized(att string) bool {
	for o, a := range r.Attachments {
		if o != att && !a.Released && a.authorized() {
			return true
		}
	}
	return false
}

// imageClients returns the image's header object, and its watchers and the
// owners of its exclusive lock, but for the provider itself.
func (c *cluster) imageClients(ioctx *rados.IOContext) (string, []imageClient, error) {
	ws, err := c.watchers(ioctx)
	if err != nil {
		return "", nil, err
	}
	var out []imageClient
	for _, w := range ws {
		out = append(out, imageClient{gid: w.Id, addr: w.Addr, what: "watcher"})
	}
	header, lockers, err := imageLockers(ioctx)
	if err != nil {
		return "", nil, err
	}
	self := c.self()
	for _, o := range lockers {
		if uint64(o.gid) != self {
			out = append(out, o)
		}
	}
	return header, out, nil
}

// breakLock breaks the exclusive lock c owns on the image's header.
func breakLock(ioctx *rados.IOContext, header string, c imageClient) error {
	ret, err := ioctx.BreakLock(header, imageLock, c.locker, c.cookie)
	if err != nil {
		return fmt.Errorf("breaking the image's lock: %w", err)
	}
	if ret < 0 && ret != -int(syscall.ENOENT) {
		return fmt.Errorf("breaking the image's lock: errno %d", -ret)
	}
	return nil
}

// checkBinding checks the binding a Promote names against the authorized
// one.
func (a *attachment) checkBinding(att string, req *volumeruntimev1alpha1.PromoteRequest) error {
	host, b := req.GetHost(), a.Binding
	if err := validHost(host.GetName(), host.GetUid()); err != nil {
		return err
	}
	switch {
	case b == nil:
		return refuse(eristatus.ReasonHostNotAuthorized, "attachment %s is authorized on no host", att)
	case req.GetBindingRevision() < b.Revision:
		return refuse(eristatus.ReasonStaleBindingRevision, "attachment %s is bound at revision %d, not %d", att, b.Revision, req.GetBindingRevision())
	case b.State != bindingIssued:
		return refuse(eristatus.ReasonHostNotAuthorized, "attachment %s has no credential at revision %d", att, b.Revision)
	case req.GetBindingRevision() != b.Revision || host.GetName() != b.HostName || host.GetUid() != b.HostUID:
		return refuse(eristatus.ReasonHostNotAuthorized, "attachment %s is authorized on host %s (%s) at revision %d", att, b.HostName, b.HostUID, b.Revision)
	}
	return nil
}

// revokeUnused revokes, while new access to a volume is refused for the
// pool's fence integrity or the volume's (admission.go), every credential
// of the pool that nobody uses: an incident that opens between a host's
// authorization and its Stage leaves the host nothing to stage with. Once
// the incident is over, AuthorizeHost issues another for the same binding.
//
// One that a client uses stays, and its workload runs on: what it may have
// written, or read, is the incident's to resolve, and cutting it off would
// add an outage to it. In use means a monitor session as its user, or a
// watcher or lock owner of the image that may be the attachment's.
//
// The auditor calls it at every audit while an incident is open, so one
// that a crash cut short is finished.
func (r *Runtime) revokeUnused(ctx context.Context) error {
	refused := func(volume string) error { return r.checkAdmission("the credentials", volume, nil) }
	ids, err := r.volumeIDs()
	if err != nil {
		return err
	}
	var errs []error
	for _, id := range ids {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := refused(id); err == nil {
			continue
		} else if !errors.Is(err, errAccessRefused) {
			return err
		}
		err := r.store.withLock(ctx, id, func(l *locked) error {
			rec := l.rec
			if rec == nil {
				return nil
			}
			why := refused(id)
			if !errors.Is(why, errAccessRefused) {
				return why
			}
			for _, att := range slices.Sorted(maps.Keys(rec.Attachments)) {
				a := rec.Attachments[att]
				if a.Released || !a.authorized() || rec.Handoff.unfinished() && rec.Handoff.involves(att) {
					continue
				}
				used, err := r.inUse(l, att)
				if err == nil && !used && len(a.Clients) > 0 {
					// Used before: its client may be between monitors.
					time.Sleep(r.cfg.FenceSessionGrace)
					used, err = r.inUse(l, att)
				}
				if err != nil {
					return err
				}
				if used {
					continue
				}
				// Recorded first: a call that dies in between leaves an
				// authorization that the next one revokes.
				a.Binding.State = bindingRevoking
				if err := l.save(rec); err != nil {
					return err
				}
				if err := r.exclude(ctx, l, rec, id, att, reasonIncident, excluding{}); err != nil {
					return err
				}
				a.Binding.State = bindingRevoked
				if err := l.save(rec); err != nil {
					return err
				}
				r.log.Warn("revoked an unused credential: new access to its volume is refused", "volume", id, "attachment", att, "revision", a.Binding.Revision, "host", a.Binding.HostName, "why", why)
			}
			return nil
		})
		if err != nil && !errors.Is(err, errNoVolume) {
			errs = append(errs, fmt.Errorf("volume %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// inUse reports whether a client uses attachment att's credential, or may.
func (r *Runtime) inUse(l *locked, att string) (bool, error) {
	entities, err := r.sessionEntities()
	if err != nil {
		return false, err
	}
	for _, e := range entities {
		if owner, ok := rbdconn.AttachmentOf(e); ok && owner == att {
			return true, nil
		}
	}
	_, clients, err := r.cluster.imageClients(l.ioctx)
	if err != nil {
		return false, err
	}
	for _, c := range clients {
		if _, session := entities[c.gid]; !session {
			// Nobody can tell whose it is.
			return true, nil
		}
	}
	return false, nil
}

// fencedHost returns a host-wide fence that stands on one of networks: a
// range obligation of any pool, or a whole host's (ip:0/0,
// Config.FenceBlocklistsHosts); "" when none does.
func (o *obligations) fencedHost(networks []string) string {
	hosts := map[string]bool{}
	for _, n := range networks {
		if p, err := netip.ParsePrefix(n); err == nil {
			hosts[p.Addr().String()] = true
		}
	}
	for _, key := range slices.Sorted(maps.Keys(o.Entries)) {
		e := o.Entries[key]
		if len(e.Refs) == 0 {
			continue
		}
		if e.Range {
			p, err := parseRange(e.Addr)
			if err != nil {
				continue
			}
			for h := range hosts {
				if p.Contains(netip.MustParseAddr(h)) {
					return key
				}
			}
			continue
		}
		if ip, err := addrIP(e.Addr); err == nil && hosts[ip.String()] && wholeHost(e.Addr) {
			return key
		}
	}
	return ""
}

// wholeHost reports whether a client address stands for every client of its
// IP: ip:0/0.
func wholeHost(addr string) bool {
	a, err := canonAddr(addr)
	if err != nil {
		return false
	}
	ip, err := addrIP(a)
	return err == nil && a == netip.AddrPortFrom(ip, 0).String()+"/0"
}
