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
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/internal/grant"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Host bindings (M4). Publish gives no access: an attachment gets a cephx
// user only from AuthorizeHost, for the one host incarnation its cell
// committed it to. The credential is the user's name and key, unique per
// attachment and binding, and an address that only its clients state
// (clientaddr.go). Its caps are good only for clients that state it, from the
// host's addresses.
//
// The attachment's record holds its newest binding, and what may still
// work of the credentials before:
//
//   - revoking: a credential of an earlier binding may still work, though its
//     host let go of the attachment. No new one is issued;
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
//  1. the host of the binding on record let go: its statement is judged
//     (letGo), if it was given a credential. Without one nothing changes;
//  2. the binding is recorded, revoking if a credential was issued before.
//     From here on an earlier binding_revision is stale, so a delayed
//     request for it restores nothing, even if the binding is refused now
//     for an incident, a fence of its host or a missing address. The earlier
//     credential's user is deleted; then revoked. Nobody is blocklisted;
//  3. the serial of a user of its own is recorded (attachment.Serial), and the
//     address drawn for it: a user that comes to exist is always one the record names;
//  4. the user is made, under the fence integrity check of every grant
//     (admission.go);
//  5. issued is recorded, with the address among those to block
//     (attachment.Addresses), and only then the credential answered.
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
	Revision int64  `json:"revision"`
	HostName string `json:"hostName"`
	HostUID  string `json:"hostUID"`
	// Generation is the host's. Address is the one that clients of the credential
	// state: valid once there may be one.
	Generation   string     `json:"generation"`
	Address      netip.Addr `json:"address,omitzero"`
	CellUID      string     `json:"cellUID"`
	InstanceUID  string     `json:"instanceUID"`
	MachineEpoch int64      `json:"machineEpoch"`
	ReadOnly     bool       `json:"readOnly,omitempty"`
	// Networks are the host's own addresses, which the user's caps name, as /32s
	// and /128s, sorted. They are no part of the binding's identity.
	Networks []string     `json:"networks"`
	State    bindingState `json:"state"`
	// Given: a credential was issued for it, whatever became of it since. The
	// host may have used it, so only its word releases it (letGo).
	Given bool `json:"given,omitempty"`
}

// same reports whether b and o are the same binding: the addresses are no
// part of it, and the state and Given are the provider's.
func (b *binding) same(o *binding) bool {
	x, y := *b, *o
	return x.Revision == y.Revision && x.HostName == y.HostName && x.HostUID == y.HostUID && x.Generation == y.Generation && x.CellUID == y.CellUID &&
		x.InstanceUID == y.InstanceUID && x.MachineEpoch == y.MachineEpoch && x.ReadOnly == y.ReadOnly
}

// host is the host that b names.
func (b *binding) host() *corev1alpha1.HostIncarnation {
	return &corev1alpha1.HostIncarnation{Name: b.HostName, Uid: b.HostUID, Generation: b.Generation}
}

// scope is where the credential of b works.
func (b *binding) scope() rbdconn.Scope {
	return rbdconn.Scope{Client: b.Address, Networks: b.Networks}
}

// newBinding is the binding a request names, checked.
func newBinding(req *volumeruntimev1alpha1.AuthorizeHostRequest) (*binding, error) {
	b := &binding{
		Revision: req.GetBindingRevision(), HostName: req.GetHost().GetName(), HostUID: req.GetHost().GetUid(), Generation: req.GetHost().GetGeneration(),
		CellUID: req.GetCellUid(), InstanceUID: req.GetInstanceUid(), MachineEpoch: req.GetMachineEpoch(), ReadOnly: req.GetReadOnly(),
	}
	if err := subject.ValidateGeneration(req.GetHost()); err != nil {
		return nil, err
	}
	if b.CellUID == "" || b.InstanceUID == "" || b.MachineEpoch < 1 || b.Revision < 1 {
		return nil, status.Error(codes.InvalidArgument, "AuthorizeHost needs a cell_uid, an instance_uid, a machine_epoch and a binding_revision")
	}
	return b, nil
}

func refuse(reason, format string, args ...any) error {
	return eristatus.New(codes.FailedPrecondition, reason, format, args...)
}

// hostNetworks are the addresses of a host a credential is scoped to: each
// single IP, in a storage network when Config.StorageCIDRs names them. The
// others are logged and left out.
func (r *Runtime) hostNetworks(addrs []string) []string {
	nets, refused := hostRanges(addrs, r.cfg.StorageCIDRs)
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
		if a.Mode == subject.Active || a.Promoted {
			if err := rec.raisedBeside(att); err != nil {
				return err
			}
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
		if slices.Contains(rec.StaleHosts, staleHost(want.CellUID, want.HostUID)) {
			return refuse(eristatus.ReasonStaleHostIncarnation, "host %s (%s) was replaced by a later incarnation", want.HostName, want.HostUID)
		}
		if ref := req.GetDelegation(); ref != nil && newer && a.authorized() {
			// It is new authority, on another host.
			if err := r.checkObligationLimit(ref.GetCellUid()); err != nil {
				return err
			}
		}
		if newer {
			if err := r.letGo(ctx, l, rec, id, att, req.GetStatements(), true); err != nil {
				return err
			}
			if err := rec.said(id, att); err != nil {
				return err
			}
			// Before the checks below: a delayed request for an earlier
			// binding is stale from here on, also if this one is refused.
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
		if err := r.checkAdmission("AuthorizeHost", id); err != nil {
			return err
		}
		credential, err = r.authorize(ctx, l, rec, rc, id, att, want.Networks)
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
	if prev != nil && prev.State != bindingRevoked {
		next.State = bindingRevoking
	}
	host := want.CellUID + "/" + want.HostName
	if uid := a.Hosts[host]; uid != "" && uid != want.HostUID && !slices.Contains(rec.StaleHosts, staleHost(want.CellUID, uid)) {
		rec.StaleHosts = append(rec.StaleHosts, staleHost(want.CellUID, uid))
	}
	if a.Hosts == nil {
		a.Hosts = map[string]string{}
	}
	a.Hosts[host] = want.HostUID
	a.forgetClients()
	a.Binding = &next
	if err := l.save(rec); err != nil {
		return err
	}
	return faults.Hit("rbdruntime.authorize.recorded")
}

// staleHost is a host incarnation of a cell in record.StaleHosts.
func staleHost(cell, uid string) string { return cell + "/" + uid }

// authorize brings the recorded binding of attachment att to issued (steps
// 2 to 5) and returns its credential. rc has the attachment as the writer that it
// becomes with a credential.
func (r *Runtime) authorize(ctx context.Context, l *locked, rec *record, rc *subject.Record, id, att string, networks []string) ([]byte, error) {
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
		return rbdconn.Connection{User: rbdconn.User(att, a.Serial), Key: key, Address: b.Address}.Credential()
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
			if err != nil && !errors.Is(err, errUserEnded) {
				return nil, err
			}
			if err == nil {
				if o, err := r.readFenceRecord(); err == nil && o.blocks(b.Address) {
					r.log.Error("the address of an attachment in use is blocked, but nobody cut it off: an attachment of another volume had the same one, or its Fence died. Its disk gets I/O errors until its Machine starts anew: the next credential has another address", "volume", id, "attachment", att, "host", b.HostName, "address", b.Address)
				}
				return credential(key), r.noteClients(l, rec, att)
			}
		}
		// Its user is gone, or gets no rights any more, though the provider recorded no
		// revocation: a Fence cut short, or somebody else deleted it. The attachment stays on this
		// host, which gets another user for it; its clients so far stay on
		// record, and its host answers for them all.
		ss, err := r.cluster.sessions()
		if err != nil {
			return nil, err
		}
		if err := noteSessions(l, rec, att, ss); err != nil {
			return nil, err
		}
		r.log.Warn("the user of an authorized host is gone, or a Fence that did not finish ended it; the host gets another", "volume", id, "attachment", att, "user", rbdconn.User(att, a.Serial))
		b.State = bindingRevoked
		if err := save("vanished"); err != nil {
			return nil, err
		}
	}
	if b.State == bindingRevoking {
		if err := r.revokeBinding(id, att, a); err != nil {
			r.recoverFrom(err)
			return nil, refuse(eristatus.ReasonPreviousBindingNotRevoked, "the credential of attachment %s's earlier binding is not revoked yet: %v", att, err)
		}
		b.State = bindingRevoked
		if err := save("revoked"); err != nil {
			return nil, err
		}
	}

	// A user of the current serial was made by a call that died before it
	// answered: nobody has its key, and it goes.
	if err := r.deleteUsers(id, att, a); err != nil {
		return nil, r.notReady(err)
	}
	if err := r.breakDeadLocks(l.ioctx, rec, id, att); err != nil {
		return nil, r.notReady(err)
	}
	address, err := r.newAddress(rec)
	if err != nil {
		return nil, r.notReady(err)
	}
	// With the serial, before the credential exists: who may write, and that what
	// an earlier binding's host said of its writes says nothing of this one's.
	a.Outcome, a.Over = "", false
	rec.setSubject(rc)
	a.Serial++
	a.RaisePending = false // It is of the user before.
	b.Address, b.Networks = address, networks
	where := b.scope()
	if err := save("numbered"); err != nil {
		return nil, err
	}
	if r.beforeGrant != nil {
		if err := r.beforeGrant(); err != nil {
			return nil, err
		}
	}
	// A user that is not issued goes at once, best effort: nobody has its key.
	// Else the next call that deletes users finds it (deleteUsers).
	drop := func() {
		if err := r.deleteUsers(id, att, a); err != nil {
			r.log.Warn("deleting a user that was not issued", "volume", id, "attachment", att, "user", rbdconn.User(att, a.Serial), "error", err)
		}
	}
	var key string
	err = r.grantUnderFenceIntegrity(ctx, access{verb: "AuthorizeHost", volume: id, undo: drop, grant: func() error {
		// A read-write MIGRATION_TARGET's user may only read until its
		// Promote.
		var err error
		key, err = r.cluster.ensureEntity(a.entity(att), id, imageID, where, a.readOnlyCaps(), r.cfg.AttachmentKeyType)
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
	b.State, b.Given = bindingIssued, true
	// Those of a credential that an incident ended stay: the host answers for all.
	a.Addresses, a.Cut = append(a.Addresses, b.Address), false
	if err := save("issued"); err != nil {
		// No other call issues this serial: had one taken the lock over, it
		// went on to the next.
		drop()
		return nil, err
	}
	r.sessionCache.forget()
	r.log.Info("authorized the host", "volume", id, "attachment", att, "revision", b.Revision, "host", b.HostName, "hostUID", b.HostUID, "generation", b.Generation, "address", b.Address, "networks", b.Networks, "user", rbdconn.User(att, a.Serial))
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
// a user: one deleted meanwhile fails it, and the next call sees it gone. One that a
// Fence ended gets no caps any more (errUserEnded). Nor may
// it ever give a target before its Promote more than a reader's caps: the target
// would be released without its host's word all the same (neverRaised).
func (r *Runtime) reissue(ctx context.Context, l *locked, rec *record, id, att, imageID string, networks []string) (string, error) {
	a := rec.Attachments[att]
	entity := a.entity(att)
	if !slices.Equal(a.Binding.Networks, networks) {
		// Recorded first: the caps follow the record, whatever dies.
		r.log.Info("the authorized host's addresses changed", "volume", id, "attachment", att, "from", a.Binding.Networks, "to", networks)
		a.Binding.Networks = networks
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
	where := a.Binding.scope()
	mon, osd := rbdconn.Caps(r.cfg.Pool, id, ImageName, imageID, where, a.readOnlyCaps())
	if u.caps["mon"] == mon && u.caps["osd"] == osd {
		return u.key, nil
	}
	// New caps are new access.
	pending := a.RaisePending
	a.RaisePending = true
	if err := l.save(rec); err != nil {
		return "", err
	}
	if err := r.checkNotEnded(id, att, a); err != nil {
		return "", err
	}
	if err := r.grantUnderFenceIntegrity(ctx, access{verb: "AuthorizeHost", volume: id,
		grant: func() error { return r.cluster.setCaps(entity, id, imageID, where, a.readOnlyCaps()) },
		undo:  func() { r.restoreCaps(entity, u.caps) },
	}); err != nil {
		return "", err
	}
	a.RaisePending = pending
	return u.key, l.save(rec)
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
// attachment att's user, once each: a client seen once is excluded by a Fence,
// even if it has no session, watch or lock by then (a host cut off, whose
// tickets still work), and named by the statement that releases it. It is best
// effort: a session read that fails is left to the next repeat.
func (r *Runtime) noteClients(l *locked, rec *record, att string) error {
	ss, err := r.sessionCache.get(r.cluster.sessions)
	if err != nil {
		r.recoverFrom(err)
		r.log.Warn("reading the sessions of the authorized clients; the next AuthorizeHost reads them again", "attachment", att, "error", err)
		return nil
	}
	return noteSessions(l, rec, att, ss)
}

// noteSessions records the clients of ss that are attachment att's.
func noteSessions(l *locked, rec *record, att string, ss []monSession) error {
	a := rec.Attachments[att]
	before := len(a.Clients) + len(a.HostClients)
	for _, s := range ss {
		if s.Entity == a.entity(att) {
			a.saw(s.Addrs)
		}
	}
	if len(a.Clients)+len(a.HostClients) == before {
		return nil
	}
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

// reasonIncident is the reason of the fence obligations that the revocation of an
// unused credential leaves (revokeUnused).
const reasonIncident = "IntegrityIncident"

// revokeBinding deletes the users of attachment att's earlier bindings, whose
// hosts let go.
func (r *Runtime) revokeBinding(id, att string, a *attachment) error {
	if r.revoking != nil {
		if err := r.revoking(att); err != nil {
			return err
		}
	}
	return r.deleteUsers(id, att, a)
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

// promotable checks that a, whose id is att, can be promoted for the host and
// generation that req names.
func (r *Runtime) promotable(att string, a *attachment, req *volumeruntimev1alpha1.PromoteRequest) error {
	host := req.GetHost()
	if err := subject.ValidateGeneration(host); err != nil {
		return err
	}
	return a.checkBinding(att, req)
}

// checkBinding checks the binding a Promote names against the authorized
// one.
func (a *attachment) checkBinding(att string, req *volumeruntimev1alpha1.PromoteRequest) error {
	host, b := req.GetHost(), a.Binding
	switch {
	case b == nil:
		return refuse(eristatus.ReasonHostNotAuthorized, "attachment %s is authorized on no host", att)
	case req.GetBindingRevision() < b.Revision:
		return refuse(eristatus.ReasonStaleBindingRevision, "attachment %s is bound at revision %d, not %d", att, b.Revision, req.GetBindingRevision())
	case b.State != bindingIssued:
		return refuse(eristatus.ReasonHostNotAuthorized, "attachment %s has no credential at revision %d", att, b.Revision)
	case req.GetBindingRevision() != b.Revision || !proto.Equal(host, b.host()):
		return refuse(eristatus.ReasonHostNotAuthorized, "attachment %s is authorized on host %s (%s), generation %s, at revision %d", att, b.HostName, b.HostUID, b.Generation, b.Revision)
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
// watcher or lock owner of the image that states its address. One that nobody sees,
// a mapping under way say, is cut off with it (Runtime.cut).
//
// The auditor calls it at every audit while an incident is open, so one
// that a crash cut short is finished.
func (r *Runtime) revokeUnused(ctx context.Context) error {
	refused := func(volume string) error { return r.checkAdmission("the credentials", volume) }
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
				if a.Released || !a.authorized() {
					continue
				}
				used, err := r.inUse(l, a, att)
				if err == nil && !used && len(a.Clients) > 0 {
					// Used before: its client may be between monitors.
					time.Sleep(r.cfg.FenceSessionGrace)
					used, err = r.inUse(l, a, att)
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
				if err := r.cut(ctx, l, rec, id, []string{att}, reasonIncident, 0, false); err != nil {
					return err
				}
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

// inUse reports whether a client uses attachment att's credential.
func (r *Runtime) inUse(l *locked, a *attachment, att string) (bool, error) {
	ss, err := r.cluster.sessions()
	if err != nil {
		return false, err
	}
	for _, s := range ss {
		if a.owned(att, s.Entity) {
			return true, nil
		}
	}
	ws, err := r.cluster.watchers(l.ioctx)
	if err != nil {
		return false, err
	}
	_, owners, err := imageLockers(l.ioctx)
	if err != nil {
		return false, err
	}
	for _, w := range ws {
		owners = append(owners, imageClient{addr: w.Addr})
	}
	return slices.ContainsFunc(owners, func(c imageClient) bool {
		ip, err := addrIP(c.addr)
		return err == nil && slices.Contains(a.Addresses, ip)
	}), nil
}
