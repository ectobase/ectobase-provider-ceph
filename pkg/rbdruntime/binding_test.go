// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// credentialWorks reports whether the monitors let a client in with
// credential, of attachment att.
func credentialWorks(t testing.TB, att string, credential []byte) bool {
	t.Helper()
	user, key, ok := strings.Cut(string(credential), ":")
	if owner, mine := rbdconn.AttachmentOfUser(user); !ok || !mine || owner != att {
		t.Fatalf("the credential is of user %q, not attachment %s's", user, att)
	}
	conn, err := cephtest.Shared(t).ConnectAs(user, key)
	if err != nil {
		return false
	}
	conn.Shutdown()
	return true
}

// openIncident is the conformance suite's: it records an incident and
// returns what removes it. Ceph's integrity is the pool's, whatever the
// host (assess.go); a volume's is an incident whose fence is acknowledged
// and whose volume is not resolved.
func openIncident(rt *Runtime) func(t *testing.T, scope, volumeID string, host *corev1alpha1.HostIncarnation) func() {
	return func(t *testing.T, scope, volumeID string, _ *corev1alpha1.HostIncarnation) func() {
		t.Helper()
		in := &incidentRecord{ID: "test-" + randHex(4), Entry: "range 192.0.2.99/32", Kind: IncidentMissing, At: time.Now(), Pools: []string{rt.cfg.Pool}, Volumes: []string{"another"}}
		if scope == conformance.IncidentScopes[0] {
			in.Volumes = []string{volumeID}
			in.Acknowledged = &acknowledgement{At: time.Now(), Note: "test"}
		}
		if err := rt.store.withObligations(context.Background(), func(tx *obligationTx) error {
			tx.o.Incidents = append(tx.o.Incidents, in)
			return tx.save()
		}); err != nil {
			t.Fatal(err)
		}
		end := func() {
			if err := rt.store.withObligations(context.Background(), func(tx *obligationTx) error {
				tx.o.Incidents = slices.DeleteFunc(tx.o.Incidents, func(i *incidentRecord) bool { return i.ID == in.ID })
				return tx.save()
			}); err != nil {
				t.Error(err)
			}
		}
		t.Cleanup(end)
		return end
	}
}

// usersOf returns the cephx users attachment att has.
func usersOf(t testing.TB, att string) []string {
	t.Helper()
	out, info, err := cephtest.Shared(t).Admin(t).MonCommand([]byte(`{"prefix":"auth ls","format":"json"}`))
	if err != nil {
		t.Fatalf("auth ls: %v (%s)", err, info)
	}
	var all struct {
		Dump []struct {
			Entity string `json:"entity"`
		} `json:"auth_dump"`
	}
	if err := json.Unmarshal(out, &all); err != nil {
		t.Fatal(err)
	}
	var users []string
	for _, u := range all.Dump {
		if owner, ok := rbdconn.AttachmentOf(u.Entity); ok && owner == att {
			users = append(users, strings.TrimPrefix(u.Entity, "client."))
		}
	}
	return users
}

// boundFixture is a published attachment of a new volume, and its first
// binding, not authorized yet.
type boundFixture struct {
	rt  *Runtime
	vol string
	att string
	req *volumeruntimev1alpha1.AuthorizeHostRequest
}

func newBoundFixture(t *testing.T, rt *Runtime) *boundFixture {
	t.Helper()
	f := &boundFixture{rt: rt, vol: newReadyVolume(t, rt), att: newAttachmentID()}
	pub := publishReq(f.att, f.vol, 1, active)
	t.Cleanup(func() { _ = unpublish(rt, f.att, f.vol) })
	if _, err := rt.Publish(t.Context(), pub); err != nil {
		t.Fatal(err)
	}
	f.req = bindReq(pub)
	return f
}

// rebound is req at the next revision, on another host.
func rebound(req *volumeruntimev1alpha1.AuthorizeHostRequest) *volumeruntimev1alpha1.AuthorizeHostRequest {
	next := proto.CloneOf(req)
	next.BindingRevision++
	next.Host = &corev1alpha1.HostIncarnation{Name: fmt.Sprintf("host-%d", next.BindingRevision), Uid: fmt.Sprintf("host-uid-%d", next.BindingRevision)}
	return next
}

func authorize(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.AuthorizeHostRequest) string {
	t.Helper()
	resp, err := rt.AuthorizeHost(context.Background(), req)
	if err != nil {
		t.Fatalf("AuthorizeHost at revision %d: %v", req.GetBindingRevision(), err)
	}
	if len(resp.GetCredential()) == 0 {
		t.Fatalf("AuthorizeHost at revision %d answered no credential", req.GetBindingRevision())
	}
	return string(resp.GetCredential())
}

func (f *boundFixture) refused(t testing.TB, req *volumeruntimev1alpha1.AuthorizeHostRequest, reason, what string) {
	t.Helper()
	resp, err := f.rt.AuthorizeHost(context.Background(), req)
	expectReason(t, err, reason, what)
	if len(resp.GetCredential()) > 0 {
		t.Fatalf("%s: refused with a credential", what)
	}
}

// recordOf reads volume id's record and its version.
func recordOf(t testing.TB, rt *Runtime, id string) (*record, uint64) {
	t.Helper()
	ns, oid := recordRef(id)
	ioctx, err := rt.cluster.ioctx(ns)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	rec, version, err := readRecord(ioctx.IOContext, oid)
	if err != nil {
		t.Fatal(err)
	}
	return rec, version
}

// writerAs connects with credential and writes the volume's image, without
// a watch or a lock.
func writerAs(t *testing.T, credential, id string) *writer {
	t.Helper()
	user, key, _ := strings.Cut(credential, ":")
	conn, err := cephtest.Shared(t).ConnectAs(user, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	return newWriter(t, conn, id)
}

// lockerWriter opens the image with credential and writes: it watches the
// image and holds its exclusive lock.
func lockerWriter(t *testing.T, credential, id string) *rbd.Image {
	t.Helper()
	img, err := openAs(t, credential, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	if err := tryWrite(img, 1); err != nil {
		t.Fatalf("the authorized client's write: %v", err)
	}
	return img
}

// TestNoCredentialBeforeAuthorizeHost: Publish, repeated, leaves no cephx
// user of the attachment, nor do the AuthorizeHosts that are refused; the
// first one granted makes exactly one. No log line, answer or error holds a
// key.
func TestNoCredentialBeforeAuthorizeHost(t *testing.T) {
	cfg := testConfig(t)
	var logs bytes.Buffer
	cfg.Log = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	rt := newRuntimeWith(t, cfg)
	f := newBoundFixture(t, rt)
	resp, err := rt.Publish(t.Context(), publishReq(f.att, f.vol, 1, active))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetConnection().GetCredential()) != 0 {
		t.Fatal("Publish answered a credential")
	}
	none := func(what string) {
		t.Helper()
		if users := usersOf(t, f.att); len(users) != 0 {
			t.Fatalf("%s: the attachment has users %v", what, users)
		}
	}
	none("after Publish")

	end := openIncident(rt)(t, "Provider", f.vol, nil)
	f.refused(t, f.req, eristatus.ReasonIntegrityIncident, "under an incident")
	end()
	none("after a refusal for an incident")
	noAddr := proto.CloneOf(f.req)
	noAddr.Addresses = nil
	f.refused(t, noAddr, eristatus.ReasonProviderNotReady, "a host without an address")
	wrongMode := proto.CloneOf(f.req)
	wrongMode.Mode = target
	f.refused(t, wrongMode, eristatus.ReasonModeConflict, "another mode")
	for what, change := range map[string]func(*volumeruntimev1alpha1.AuthorizeHostRequest){
		"no host uid":         func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.Host.Uid = "" },
		"no cell":             func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.CellUid = "" },
		"no instance":         func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.InstanceUid = "" },
		"no machine epoch":    func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.MachineEpoch = 0 },
		"no binding revision": func(r *volumeruntimev1alpha1.AuthorizeHostRequest) { r.BindingRevision = 0 },
	} {
		bad := proto.CloneOf(f.req)
		change(bad)
		_, err := rt.AuthorizeHost(t.Context(), bad)
		expectCode(t, err, codes.InvalidArgument, "AuthorizeHost with "+what)
	}
	none("after the other refusals")

	credential := authorize(t, rt, f.req)
	if users := usersOf(t, f.att); !slices.Equal(users, []string{rbdconn.User(f.att, 1)}) {
		t.Fatalf("users after AuthorizeHost: %v, want one", users)
	}
	next := authorize(t, rt, rebound(f.req))
	for _, c := range []string{credential, next} {
		if strings.Contains(logs.String(), secretOf(c)) {
			t.Fatal("the provider logged a key")
		}
	}
	if logs.Len() == 0 {
		t.Fatal("the provider logged nothing: the check of the log proves nothing")
	}
}

// TestCredentialWorksFromTheHostsAddressesOnly: a client that connects from
// another address than the binding's reaches nothing with the credential.
// When the host's addresses change, the same binding's next AuthorizeHost
// moves the credential, unchanged, to the new ones.
func TestCredentialWorksFromTheHostsAddressesOnly(t *testing.T) {
	preload := buildBindShim(t)
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	const host, elsewhere = "127.0.0.6", "127.0.0.7"
	f.req.Addresses = []string{host}
	credential := authorize(t, rt, f.req)
	user, key, _ := strings.Cut(credential, ":")

	dir := t.TempDir()
	keyring, conf := filepath.Join(dir, "keyring"), filepath.Join(dir, "ceph.conf")
	if err := os.WriteFile(keyring, fmt.Appendf(nil, "[client.%s]\n\tkey = %s\n", user, key), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(conf, fmt.Appendf(nil, "[global]\nfsid = %s\nmon_host = %s\nkeyring = %s\nrados_mon_op_timeout = 3\nrados_osd_op_timeout = 3\n", c.FSID, c.MonHost, keyring), 0o600); err != nil {
		t.Fatal(err)
	}
	src := fmt.Sprintf(`json:{"driver":"raw","file":{"driver":"rbd","pool":%q,"namespace":%q,"image":%q,"user":%q,"conf":%q}}`, c.Pool, f.vol, ImageName, user, conf)
	reads := func(ip string) bool {
		t.Helper()
		q := startQemuIO(t, src, "PATH="+os.Getenv("PATH"), "LD_PRELOAD="+preload, "ECTOBASE_TEST_BIND_ADDR="+ip)
		// Without a file open, qemu-io says so to every command.
		out := q.do(t, "read -P 0 0 4k", "read 4096/4096", "failed", "no file open")
		return strings.Contains(out, "read 4096/4096")
	}
	if !reads(host) {
		t.Fatal("the credential does not work from the host's address")
	}
	if reads(elsewhere) {
		t.Fatal("the credential works from another address")
	}
	f.req.Addresses = []string{elsewhere}
	if again := authorize(t, rt, f.req); again != credential {
		t.Fatal("the host's new address changed the credential")
	}
	if !reads(elsewhere) {
		t.Fatal("the credential does not work from the host's new address")
	}
	if reads(host) {
		t.Fatal("the credential still works from the address the host no longer has")
	}
}

// TestNewerBindingCutsTheEarlierOff: AuthorizeHost of a newer binding
// answers only once the earlier credential is useless: its user is gone, a
// client that writes without a watch is cut off, and so is the one that
// holds the image's lock, whose lock the new host's client takes at once.
// A delayed request of the earlier binding, and one for the earlier
// incarnation of a host at any later revision, change and restore nothing.
func TestNewerBindingCutsTheEarlierOff(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	old := authorize(t, rt, f.req)
	img, w := lockerWriter(t, old, f.vol), writerAs(t, old, f.vol)

	// The same host, made anew: another incarnation at the same address.
	next := proto.CloneOf(f.req)
	next.BindingRevision, next.Host.Uid = 2, "host-a-uid-2"
	fresh := authorize(t, rt, next)
	if fresh == old {
		t.Fatal("the newer binding got the earlier credential")
	}
	w.expectCutOff(t, "a newer binding")
	if err := tryWrite(img, 2); err == nil {
		t.Fatal("the earlier binding's lock owner still writes")
	}
	if credentialWorks(t, f.att, []byte(old)) {
		t.Fatal("the earlier credential still lets a client in")
	}
	lockerWriter(t, fresh, f.vol)
	for _, o := range obligationsOf(t, rt, f.vol) {
		if o.Reason != reasonRebind || o.Holder != attachmentHolder(f.att) || !o.Installed {
			t.Fatalf("obligation %+v, want the earlier clients', installed", o)
		}
	}

	f.refused(t, f.req, eristatus.ReasonStaleBindingRevision, "a delayed AuthorizeHost of the earlier binding")
	stale := proto.CloneOf(f.req)
	stale.BindingRevision = 3
	f.refused(t, stale, eristatus.ReasonStaleHostIncarnation, "the replaced incarnation at a later revision")
	if users := usersOf(t, f.att); !slices.Equal(users, []string{rbdconn.User(f.att, 2)}) {
		t.Fatalf("users %v, want the newer binding's only", users)
	}
	if again := authorize(t, rt, next); again != fresh {
		t.Fatal("the refused requests changed the credential")
	}
	// Nor for another attachment of the volume.
	other := publishReq(newAttachmentID(), f.vol, 2, active)
	t.Cleanup(func() { _ = unpublish(rt, other.GetAttachmentId(), f.vol) })
	if _, err := rt.Publish(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	_, err := rt.AuthorizeHost(t.Context(), bindReq(other))
	expectReason(t, err, eristatus.ReasonStaleHostIncarnation, "the replaced incarnation for another attachment")
}

// TestARefusedBindingIsRecorded: a newer binding refused for an incident or
// a missing address makes the earlier one stale all the same, so a delayed
// request for it restores nothing once the reason is gone. The refusal cuts
// off no running client; the binding's own repeat does.
func TestARefusedBindingIsRecorded(t *testing.T) {
	rt := newRuntime(t)
	for what, c := range map[string]struct {
		reason string
		refuse func(t *testing.T, f *boundFixture, req *volumeruntimev1alpha1.AuthorizeHostRequest) (end func())
	}{
		"an incident": {eristatus.ReasonIntegrityIncident, func(t *testing.T, f *boundFixture, _ *volumeruntimev1alpha1.AuthorizeHostRequest) func() {
			return openIncident(rt)(t, conformance.IncidentScopes[0], f.vol, nil)
		}},
		"no address": {eristatus.ReasonProviderNotReady, func(_ *testing.T, _ *boundFixture, req *volumeruntimev1alpha1.AuthorizeHostRequest) func() {
			addrs := req.Addresses
			req.Addresses = nil
			return func() { req.Addresses = addrs }
		}},
	} {
		t.Run(what, func(t *testing.T) {
			f := newBoundFixture(t, rt)
			releaseLater(t, rt, f.vol)
			w := writerAs(t, authorize(t, rt, f.req), f.vol)
			next := rebound(f.req)
			end := c.refuse(t, f, next)
			f.refused(t, next, c.reason, "the newer binding")
			end()
			f.refused(t, f.req, eristatus.ReasonStaleBindingRevision, "a delayed AuthorizeHost of the earlier binding")
			if err := w.write(); err != nil {
				t.Fatalf("the refusal cut the running client off: %v", err)
			}
			authorize(t, rt, next)
			w.expectCutOff(t, "the newer binding")
		})
	}
}

// TestReleaseOfARebindObligation: an earlier binding's obligation is
// released on evidence while the attachment has its newer credential,
// which is another user.
func TestReleaseOfARebindObligation(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	openClient(t, rt, authorize(t, rt, f.req), f.vol)
	authorize(t, rt, rebound(f.req))
	o := obligationOf(t, rt, f.vol, attachmentHolder(f.att))
	_, seq, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.ReleaseFence(t.Context(), FenceRelease{Obligations: []string{o.ID}, AsOf: seq, Evidence: EvidenceUnmapped, Note: "test"}); err != nil {
		t.Fatalf("the release of the earlier binding's obligation: %v", err)
	}
}

// TestAuthorizeAfterACrash: a provider that dies between any two steps of a
// newer binding's authorization leaves what a new provider completes. Until
// then no answer holds a credential; after it the earlier one is useless,
// its lock broken, exactly one user is left, and a delayed request of the
// earlier binding is stale.
func TestAuthorizeAfterACrash(t *testing.T) {
	for _, point := range []string{
		"rbdruntime.authorize.recorded", "rbdruntime.revoke.deleted", "rbdruntime.exclude.user", "rbdruntime.exclude.cut",
		"rbdruntime.authorize.revoked", "rbdruntime.authorize.numbered", "rbdruntime.authorize.created", "rbdruntime.authorize.issued",
	} {
		t.Run(point, func(t *testing.T) {
			f := newBoundFixture(t, newRuntime(t))
			releaseLater(t, f.rt, f.vol)
			old := authorize(t, f.rt, f.req)
			img, w := lockerWriter(t, old, f.vol), writerAs(t, old, f.vol)
			next := rebound(f.req)
			hit := false
			reset := faults.Set(point, func() error { hit = true; return errors.New("crash") })
			resp, err := f.rt.AuthorizeHost(t.Context(), next)
			reset()
			if err == nil || len(resp.GetCredential()) > 0 || !hit {
				t.Fatalf("AuthorizeHost passed its fault: %v (hit %v)", err, hit)
			}
			f.rt = newRuntime(t)
			f.refused(t, f.req, eristatus.ReasonStaleBindingRevision, "a delayed AuthorizeHost of the earlier binding after the crash")
			fresh := authorize(t, f.rt, next)
			w.expectCutOff(t, "the newer binding")
			if err := tryWrite(img, 2); err == nil {
				t.Fatal("the earlier binding's lock owner still writes")
			}
			if credentialWorks(t, f.att, []byte(old)) {
				t.Fatal("the earlier credential still lets a client in")
			}
			if users := usersOf(t, f.att); len(users) != 1 || !strings.HasPrefix(fresh, users[0]+":") {
				t.Fatalf("users %v, want the newer credential's only", users)
			}
			lockerWriter(t, fresh, f.vol)
			if again := authorize(t, f.rt, next); again != fresh {
				t.Fatal("a repeat after the crash answers another credential")
			}
		})
	}
}

// TestACallThatLostItsLockLeavesNoUser: an AuthorizeHost that lost the
// volume's lock before it made its user, and goes on while another has
// issued the credential, answers nothing and leaves no user: the other
// credential stands.
func TestACallThatLostItsLockLeavesNoUser(t *testing.T) {
	first, second := newRuntime(t), newRuntime(t)
	f := newBoundFixture(t, first)
	var issued string
	first.beforeGrant = func() error {
		ns, oid := recordRef(f.vol)
		ioctx, err := first.cluster.ioctx(ns)
		if err != nil {
			return err
		}
		defer ioctx.Destroy()
		info, err := ioctx.ListLockers(oid, lockName)
		if err != nil {
			return err
		}
		for i := range info.Clients {
			if _, err := ioctx.BreakLock(oid, lockName, info.Clients[i], info.Cookies[i]); err != nil {
				return err
			}
		}
		issued = authorize(t, second, f.req)
		return nil
	}
	resp, err := first.AuthorizeHost(t.Context(), f.req)
	first.beforeGrant = nil
	if err == nil || len(resp.GetCredential()) > 0 {
		t.Fatalf("the call that lost its lock answered: %v", err)
	}
	if users := usersOf(t, f.att); len(users) != 1 || !strings.HasPrefix(issued, users[0]+":") {
		t.Fatalf("users %v, want the other call's only", users)
	}
	if again := authorize(t, first, f.req); again != issued {
		t.Fatal("the credential issued by the other call changed")
	}
}

// TestAuthorizationSurvivesTheProvider: a repeated AuthorizeHost, also from
// a restarted provider, answers the same credential, writes nothing once it
// knows the client, and leaves the running client alone. While Ceph refuses
// an answer, the call is Unavailable, no decided refusal: core leaves the
// authorization as it is.
func TestAuthorizationSurvivesTheProvider(t *testing.T) {
	cfg := testConfig(t)
	first, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second := newRuntimeWith(t, cfg)
	f := newBoundFixture(t, second)
	credential := authorize(t, first, f.req)
	img, w := lockerWriter(t, credential, f.vol), writerAs(t, credential, f.vol)
	first.sessionCache.forget()
	if again := authorize(t, first, f.req); again != credential {
		t.Fatal("a repeat changed the credential")
	}
	rec, version := recordOf(t, first, f.vol)
	if n := len(rec.Attachments[f.att].Clients); n < 2 {
		t.Fatalf("the record knows %d clients of the credential, want both", n)
	}
	first.Close()
	for range 3 {
		if again := authorize(t, second, f.req); again != credential {
			t.Fatal("a restarted provider changed the credential")
		}
	}
	// A call takes and drops the record's lock, a version each.
	if _, now := recordOf(t, second, f.vol); now != version+2*3 {
		t.Fatalf("the repeats wrote the record: version %d, was %d", now, version)
	}
	reset := faults.Set("rbdruntime.authorize.read", func() error { return errors.New("the cluster does not answer") })
	_, err = second.AuthorizeHost(t.Context(), f.req)
	reset()
	expectCode(t, err, codes.Unavailable, "a repeat during an outage")
	noAddr := proto.CloneOf(f.req)
	noAddr.Addresses = nil
	_, err = second.AuthorizeHost(t.Context(), noAddr)
	expectCode(t, err, codes.Unavailable, "a repeat for a host that reports no address yet")
	if err := tryWrite(img, 3); err != nil {
		t.Fatalf("the running client's write: %v", err)
	}
	if err := w.write(); err != nil {
		t.Fatalf("the running client's write: %v", err)
	}
	if obs := obligationsOf(t, second, f.vol); len(obs) != 0 {
		t.Fatalf("the repeats left obligations: %+v", obs)
	}
}

// TestAnIncidentRevokesUnusedCredentials: an incident that opens between a
// host's authorization and its Stage leaves the credential useless; that of
// a running client stays, and the client writes on. Once the incident is
// over, the same binding gets another credential, and the running one its
// own again.
func TestAnIncidentRevokesUnusedCredentials(t *testing.T) {
	cfg := testConfig(t)
	cfg.FenceSessionGrace = time.Second
	rt := newRuntimeWith(t, cfg)
	unused, running := newBoundFixture(t, rt), newBoundFixture(t, rt)
	before, used := authorize(t, rt, unused.req), authorize(t, rt, running.req)
	img, w := lockerWriter(t, used, running.vol), writerAs(t, used, running.vol)

	for _, scope := range []string{"Volume", "Provider"} {
		end := openIncident(rt)(t, scope, unused.vol, nil)
		if _, err := rt.AuditFences(t.Context()); err != nil {
			t.Fatal(err)
		}
		if users := usersOf(t, unused.att); len(users) != 0 || credentialWorks(t, unused.att, []byte(before)) {
			t.Fatalf("an incident of scope %s left the unused credential working (users %v)", scope, users)
		}
		unused.refused(t, unused.req, eristatus.ReasonIntegrityIncident, "AuthorizeHost under an incident of scope "+scope)
		if err := tryWrite(img, 2); err != nil {
			t.Fatalf("the running client's write under an incident of scope %s: %v", scope, err)
		}
		if err := w.write(); err != nil {
			t.Fatalf("the running client's write under an incident of scope %s: %v", scope, err)
		}
		end()
		after := authorize(t, rt, unused.req)
		if after == before {
			t.Fatal("the revoked credential came back")
		}
		before = after
		if again := authorize(t, rt, running.req); again != used {
			t.Fatal("the incident changed the running client's credential")
		}
	}
}

// TestAnIncidentsRevocationAfterACrash: a sweep that dies after it began to
// revoke is finished by the next.
func TestAnIncidentsRevocationAfterACrash(t *testing.T) {
	cfg := testConfig(t)
	cfg.FenceSessionGrace = time.Second
	rt := newRuntimeWith(t, cfg)
	f := newBoundFixture(t, rt)
	credential := authorize(t, rt, f.req)
	defer openIncident(rt)(t, "Provider", f.vol, nil)()
	reset := faults.Set("rbdruntime.exclude.user", func() error { return errors.New("crash") })
	_, err := rt.AuditFences(t.Context())
	reset()
	if err == nil {
		t.Fatal("the sweep passed its fault")
	}
	if rec, _ := recordOf(t, rt, f.vol); rec.Attachments[f.att].Binding.State != bindingRevoking {
		t.Fatalf("the record after the crash: %+v, want the revocation pending", rec.Attachments[f.att].Binding)
	}
	if _, err := newRuntimeWith(t, cfg).AuditFences(t.Context()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := recordOf(t, rt, f.vol); rec.Attachments[f.att].Binding.State != bindingRevoked {
		t.Fatalf("the record after the next sweep: %+v, want it revoked", rec.Attachments[f.att].Binding)
	}
	if credentialWorks(t, f.att, []byte(credential)) {
		t.Fatal("the credential still works")
	}
}

// seenOnce has a client connect as req's user, seen by a repeat of req, and
// returns its instances once it has no session any more: as if its host
// were cut off, its tickets still working.
func seenOnce(t *testing.T, rt *Runtime, req *volumeruntimev1alpha1.AuthorizeHostRequest) []string {
	t.Helper()
	user, key, _ := strings.Cut(authorize(t, rt, req), ":")
	conn, err := cephtest.Shared(t).ConnectAs(user, key)
	if err != nil {
		t.Fatal(err)
	}
	authorize(t, rt, req)
	rt.sessionCache.forget()
	authorize(t, rt, req)
	conn.Shutdown()
	rec, _ := recordOf(t, rt, req.GetVolumeId())
	clients := rec.Attachments[req.GetAttachmentId()].Clients
	if len(clients) == 0 {
		t.Fatal("the repeat did not record the client")
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ss, err := rt.cluster.sessions()
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(ss, func(s monSession) bool { return s.Entity == "client."+user }) {
			return clients
		}
		if time.Now().After(deadline) {
			t.Fatal("the client's session stays")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestUnpublishExcludesAClientSeenOnce: a client that a repeat saw, and
// that shows no sign of life at the Unpublish, is blocklisted. When the
// cell confirmed that the holder unstaged the volume, it is for as long as
// the client's tickets may work, without an obligation: after a clean
// detach an operator has nothing to release. Else the client may be on a
// host that is cut off, and it is an obligation until 2106.
func TestUnpublishExcludesAClientSeenOnce(t *testing.T) {
	for _, released := range []bool{true, false} {
		t.Run(fmt.Sprintf("holder released %v", released), func(t *testing.T) { unpublishAfterAClientSeenOnce(t, released) })
	}
}

func unpublishAfterAClientSeenOnce(t *testing.T, released bool) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	clients := seenOnce(t, rt, f.req)
	if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.att, VolumeId: f.vol, Epoch: 1, HolderReleased: released}); err != nil {
		t.Fatal(err)
	}
	if obs := obligationsOf(t, rt, f.vol); released != (len(obs) == 0) {
		t.Fatalf("obligations after the Unpublish: %+v", obs)
	}
	exp, err := rt.cluster.blocklistExpiry()
	if err != nil {
		t.Fatal(err)
	}
	listed := listedUntil(t)
	for _, c := range clients {
		if until := time.Until(listed[c]); !released {
			if !untilCephLatest(listed[c]) {
				t.Fatalf("%s is listed until %v, want 2106", c, listed[c])
			}
		} else if until < exp.Expire-time.Minute || until > exp.Expire+time.Minute {
			t.Fatalf("%s is listed for %v, want %v", c, until, exp.Expire)
		}
	}
	if users := usersOf(t, f.att); len(users) != 0 {
		t.Fatalf("users after the Unpublish: %v", users)
	}
}

// TestARevocationFencesAClientSeenOnce: a newer binding, an incident, a
// Fence and a writer handoff each fence such a client until 2106.
func TestARevocationFencesAClientSeenOnce(t *testing.T) {
	cfg := testConfig(t)
	cfg.FenceSessionGrace = time.Second
	rt := newRuntimeWith(t, cfg)
	for what, revoke := range map[string]func(t *testing.T, f *boundFixture){
		"a newer binding": func(t *testing.T, f *boundFixture) { authorize(t, rt, rebound(f.req)) },
		"an incident": func(t *testing.T, f *boundFixture) {
			defer openIncident(rt)(t, "Volume", f.vol, nil)()
			if _, err := rt.AuditFences(t.Context()); err != nil {
				t.Fatal(err)
			}
		},
		"a Fence": func(t *testing.T, f *boundFixture) { fence(t, rt, f.vol, "Manual") },
		"a writer handoff": func(t *testing.T, f *boundFixture) {
			tgt := publishReq(newAttachmentID(), f.vol, 2, target)
			t.Cleanup(func() { _ = unpublish(rt, tgt.GetAttachmentId(), f.vol) })
			if _, err := publishBound(rt, tgt); err != nil {
				t.Fatal(err)
			}
			if _, err := rt.Promote(t.Context(), promoteReq(tgt.GetAttachmentId(), f.vol, 2)); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(what, func(t *testing.T) {
			f := newBoundFixture(t, rt)
			releaseLater(t, rt, f.vol)
			clients := seenOnce(t, rt, f.req)
			revoke(t, f)
			listed := listedUntil(t)
			for _, c := range clients {
				if !untilCephLatest(listed[c]) {
					t.Errorf("%s is listed until %v, want 2106", c, listed[c])
				}
			}
			if len(obligationsOf(t, rt, f.vol)) == 0 {
				t.Error("no obligation")
			}
		})
	}
}

// TestPromoteNamesTheBinding: a Promote on a binding the target is not
// authorized for moves nothing: the source writes on, the target only
// reads. The epoch is checked before the binding.
func TestPromoteNamesTheBinding(t *testing.T) {
	f := newHandoffFixture(t)
	for _, c := range []struct {
		what, reason string
		change       func(*volumeruntimev1alpha1.PromoteRequest)
	}{
		{"another host", eristatus.ReasonHostNotAuthorized, func(r *volumeruntimev1alpha1.PromoteRequest) { r.Host.Name = "host-b" }},
		{"another incarnation", eristatus.ReasonHostNotAuthorized, func(r *volumeruntimev1alpha1.PromoteRequest) { r.Host.Uid = "host-a-uid-2" }},
		{"a later revision", eristatus.ReasonHostNotAuthorized, func(r *volumeruntimev1alpha1.PromoteRequest) { r.BindingRevision = 2 }},
		{"another epoch, and another host", eristatus.ReasonConflict, func(r *volumeruntimev1alpha1.PromoteRequest) { r.Epoch, r.Host.Name = 3, "host-b" }},
	} {
		req := promoteReq(f.tgt, f.vol, 2)
		c.change(req)
		_, err := f.rt.Promote(t.Context(), req)
		expectReason(t, err, c.reason, "Promote on "+c.what)
	}
	if osdCaps(t, f.src) == "" || strings.Contains(osdCaps(t, f.tgt), "rwx") {
		t.Fatal("a refused Promote revoked the source or upgraded the target")
	}
	f.write(t, f.srcImg, "the source", 5)
	if rec, _ := recordOf(t, f.rt, f.vol); rec.Handoff != nil {
		t.Fatalf("a refused Promote began a handoff: %+v", rec.Handoff)
	}
}

// TestRebindOfATargetDuringItsHandoff: a target bound to another host while
// its handoff is unfinished gets a credential that only reads; the Promote
// on the earlier binding is stale, and the one on the newer finishes the
// handoff.
func TestRebindOfATargetDuringItsHandoff(t *testing.T) {
	f := newHandoffFixture(t)
	reset := faults.Set("rbdruntime.handoff.unlocked", func() error { return errors.New("crash") })
	if err := f.promote(t, f.rt); err == nil {
		t.Fatal("Promote passed its fault")
	}
	reset()
	bound := bindReq(publishReq(f.tgt, f.vol, 2, target))
	_, err := f.rt.AuthorizeHost(t.Context(), bound)
	expectCode(t, err, codes.Unavailable, "AuthorizeHost of the target's binding during its handoff")
	next := rebound(bound)
	// The newer binding is recorded and its call dies: a repeat goes on.
	reset = faults.Set("rbdruntime.authorize.recorded", func() error { return errors.New("crash") })
	if _, err := f.rt.AuthorizeHost(t.Context(), next); err == nil {
		t.Fatal("AuthorizeHost passed its fault")
	}
	reset()
	f.tgtKey = authorize(t, f.rt, next)
	if caps := osdCapsOf(t, rbdconn.User(f.tgt, 2)); strings.Contains(caps, "rwx") || !strings.Contains(caps, "allow r class-read") {
		t.Fatalf("the rebound target's caps: %s, want read-only", caps)
	}
	expectReason(t, f.promote(t, f.rt), eristatus.ReasonStaleBindingRevision, "Promote on the earlier binding")
	if _, err := f.rt.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{AttachmentId: f.tgt, VolumeId: f.vol, Epoch: 2, Host: next.GetHost(), BindingRevision: 2}); err != nil {
		t.Fatalf("Promote on the newer binding: %v", err)
	}
	if err := tryWrite(f.srcImg, 2); err == nil {
		t.Fatal("the source still writes after the handoff")
	}
	lockerWriter(t, f.tgtKey, f.vol)
	if users := append(usersOf(t, f.src), usersOf(t, f.tgt)...); !slices.Equal(users, []string{rbdconn.User(f.tgt, 2)}) {
		t.Fatalf("users %v, want the target's newer one only", users)
	}
}

// TestAssessHosts: every host is Ready with the exclusion guarantee while
// the cluster answers; one with a host-wide fence on an address is not
// (OutstandingHostFence), and AuthorizeHost on it is HOST_NOT_AUTHORIZED,
// until the fence is released; an incident of the pool marks every host's
// fence integrity, a volume's none.
func TestAssessHosts(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	const lost = "192.0.2.120"
	assess := func() map[string]*corev1alpha1.HostReadiness {
		t.Helper()
		resp, err := rt.AssessHosts(t.Context(), &volumeruntimev1alpha1.AssessHostsRequest{Hosts: []*corev1alpha1.HostTarget{
			{Host: &corev1alpha1.HostIncarnation{Name: "h1", Uid: "u1"}, Addresses: []string{testHostAddr}},
			{Host: &corev1alpha1.HostIncarnation{Name: "h2", Uid: "u2"}, Addresses: []string{"2001:db8::120", lost}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]*corev1alpha1.HostReadiness{}
		for _, h := range resp.GetHosts() {
			if !h.GetExclusionGuarantee() {
				t.Errorf("host %s without the exclusion guarantee", h.GetHost().GetUid())
			}
			out[h.GetHost().GetUid()] = h
		}
		if len(out) != 2 {
			t.Fatalf("%d hosts answered, want 2", len(out))
		}
		return out
	}
	got := assess()
	for uid, h := range got {
		if !h.GetReady() || !h.GetFenceIntegrityHealthy() || len(h.GetIncidents()) != 0 {
			t.Fatalf("host %s: %v, want it Ready and healthy", uid, h)
		}
	}
	other := newReadyVolume(t, rt)
	releaseLater(t, rt, other)
	fence(t, rt, other, "HostLost", lost)
	got = assess()
	if !got["u1"].GetReady() || got["u2"].GetReady() || got["u2"].GetReadyReason() != ReasonOutstandingHostFence {
		t.Fatalf("with a host-wide fence on h2: %v", got)
	}
	onLost := proto.CloneOf(f.req)
	onLost.Addresses = []string{lost}
	f.refused(t, onLost, eristatus.ReasonHostNotAuthorized, "AuthorizeHost on a fenced host")
	if users := usersOf(t, f.att); len(users) != 0 {
		t.Fatalf("the refused AuthorizeHost made %v", users)
	}

	end := openIncident(rt)(t, "Volume", f.vol, nil)
	if got = assess(); !got["u1"].GetFenceIntegrityHealthy() {
		t.Fatalf("a volume's restriction marks a host: %v", got["u1"])
	}
	end()
	end = openIncident(rt)(t, "Provider", f.vol, nil)
	got = assess()
	if h := got["u1"]; h.GetFenceIntegrityHealthy() || !h.GetReady() || len(h.GetIncidents()) != 1 || h.GetIncidents()[0].GetScope() != "Provider" {
		t.Fatalf("under an incident of the pool: %v", h)
	}
	end()
}

// TestAssessHostsOfAnUnreachableCluster: with no monitor quorum every host
// is reported, in time, not Ready (ProviderUnavailable); an AuthorizeHost
// again is Unavailable, no decided refusal.
func TestAssessHostsOfAnUnreachableCluster(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	c, err := cephtest.StartWith(ctx, cephtest.Options{Mons: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	cfg := testConfig(t)
	cfg.ConfPath, cfg.KeyringPath, cfg.Pool = c.ConfPath, c.KeyringPath, c.Pool
	rt, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	pub := publishReq(newAttachmentID(), id, 1, active)
	if _, err := publishBound(rt, pub); err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{"b", "c"} {
		if err := c.StopMon(m); err != nil {
			t.Fatal(err)
		}
	}
	// The quorum is gone once the one left notices (mon_lease).
	deadline := time.Now().Add(time.Minute)
	for {
		start := time.Now()
		resp, err := rt.AssessHosts(t.Context(), &volumeruntimev1alpha1.AssessHostsRequest{Hosts: []*corev1alpha1.HostTarget{
			{Host: testHost(), Addresses: []string{testHostAddr}}, {Host: &corev1alpha1.HostIncarnation{Name: "h2", Uid: "u2"}},
		}})
		if err != nil || len(resp.GetHosts()) != 2 {
			t.Fatalf("AssessHosts without a quorum: %v, %v; want both hosts", resp, err)
		}
		if took := time.Since(start); took > 20*time.Second {
			t.Fatalf("AssessHosts took %v", took)
		}
		h := resp.GetHosts()[0]
		if !h.GetReady() && h.GetReadyReason() == ReasonProviderUnavailable && !resp.GetHosts()[1].GetReady() && h.GetExclusionGuarantee() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("without a quorum: %v", resp)
		}
		time.Sleep(time.Second)
	}
	_, err = rt.AuthorizeHost(t.Context(), bindReq(pub))
	expectCode(t, err, codes.Unavailable, "a repeated AuthorizeHost without a quorum")
}
