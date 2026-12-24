// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// ackOpenLater acknowledges, when the test ends, every incident of rt's
// pool still open: the record is the test cluster's, shared by the tests,
// and an open incident refuses every Publish of the pool.
func ackOpenLater(t testing.TB, rt *Runtime) {
	t.Helper()
	t.Cleanup(func() {
		fi, err := rt.FenceIntegrity(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		var ids []string
		for _, i := range fi.Open {
			ids = append(ids, i.ID)
		}
		if len(ids) == 0 {
			return
		}
		if _, err := rt.AcknowledgeIncident(context.Background(), ids, "test cleanup"); err != nil {
			t.Errorf("acknowledging %v: %v", ids, err)
		}
	})
}

// openIncidentOf returns rt's pool's open incident of entry key.
func openIncidentOf(t testing.TB, rt *Runtime, key string) FenceIncident {
	t.Helper()
	fi, err := rt.FenceIntegrity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range fi.Open {
		if i.Entry == key {
			return i
		}
	}
	t.Fatalf("no open incident of %s: %+v", key, fi)
	return FenceIncident{}
}

func acknowledge(t testing.TB, rt *Runtime, ids ...string) {
	t.Helper()
	if _, err := rt.AcknowledgeIncident(t.Context(), ids, "volume data checked by the test"); err != nil {
		t.Fatal(err)
	}
}

// TestPublishRefusedWhenAnIncidentOpensBeforeTheGrant (G1): a Publish
// that has admitted its attachment (tracker, pending record, image) and
// is about to make its user is refused, non-transient, when an owed
// entry of the pool goes missing in between: whether another provider's
// audit opened the incident (a), or nothing noticed yet and the Publish's
// own check against the OSD blocklist finds it (b). No user is made. The
// check is not a cached verdict: it reads the record and the blocklist
// at the grant. Once the incident is acknowledged and the volume it
// implicates resolved, the same Publish succeeds.
func TestPublishRefusedWhenAnIncidentOpensBeforeTheGrant(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	ackOpenLater(t, rt)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.90"
	key := "range " + host + "/32"
	fence(t, rt, id, "HostLost", host)
	removeOwed := func() {
		monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
	}

	for _, c := range []struct {
		name  string
		audit bool
		epoch int64
	}{{"another provider's audit", true, 2}, {"the Publish's own check", false, 3}} {
		t.Run(c.name, func(t *testing.T) {
			var opened []FenceIncident
			rt.beforeGrant = func() error {
				removeOwed()
				if c.audit {
					// Not AuditFences: its sweep of unused credentials would
					// wait for the volume's lock, which this call holds.
					res, _, err := other.audit(t.Context())
					if err != nil {
						return err
					}
					opened = res.incidents
				}
				return nil
			}
			att := newAttachmentID()
			_, err := publish(t, rt, publishReq(att, id, c.epoch, active))
			rt.beforeGrant = nil
			expectReason(t, err, eristatus.ReasonIntegrityIncident, "a Publish whose grant follows an owed entry's removal")
			if !strings.Contains(err.Error(), "new access refused") {
				t.Fatalf("the refusal %v does not say why", err)
			}
			if cephtest.Shared(t).UserExists(t, rbdconn.User(att, 1)) {
				t.Fatalf("the refused Publish made client.%s", rbdconn.User(att, 1))
			}
			in := openIncidentOf(t, rt, key)
			if c.audit && !slices.ContainsFunc(opened, func(i FenceIncident) bool { return i.ID == in.ID }) {
				t.Fatalf("the open incident %+v is not the other provider's %+v", in, opened)
			}
			if until := listedUntil(t)[host+":0/32"]; until.Unix() != cephLatest.Unix() {
				t.Fatalf("the range is listed until %v, want it reinstalled", until)
			}
			acknowledge(t, rt, in.ID)
			_, err = publish(t, rt, publishReq(att, id, c.epoch, active))
			expectVolumeRefused(t, err, "the Publish of the incident's volume once its fence is acknowledged")
			resolveVolume(t, rt, in.ID, id)
			if _, err := publish(t, rt, publishReq(att, id, c.epoch, active)); err != nil {
				t.Fatalf("the Publish once the incident is acknowledged and the volume resolved: %v", err)
			}
			if err := unpublish(rt, att, id); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestAnIncidentDuringAGrantRefusesIt (G1): an audit that finds an owed entry
// removed while a Publish is between its check and its grant does not wait for
// the grant. The Publish finds the incident before it answers: it is refused,
// and the user it made is gone. So an incident is either recorded after the
// access was given (like a running workload's), or the access is not given.
func TestAnIncidentDuringAGrantRefusesIt(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	ackOpenLater(t, rt)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.91"
	key := "range " + host + "/32"
	fence(t, rt, id, "HostLost", host)

	var ins []FenceIncident
	rt.granting = func() {
		blocklistRm(t, host)
		// Not AuditFences: its sweep would wait for the volume's lock, which
		// this call holds.
		res, _, err := other.audit(t.Context())
		if err != nil {
			t.Errorf("the audit during the grant: %v", err)
		}
		ins = res.incidents
	}
	att := newAttachmentID()
	resp, err := publish(t, rt, publishReq(att, id, 2, active))
	rt.granting = nil
	if !slices.ContainsFunc(ins, func(i FenceIncident) bool { return i.Entry == key }) {
		t.Fatalf("the audit during the grant opened %+v, want an incident of %s", ins, key)
	}
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "a Publish during whose grant the incident was recorded")
	if resp.GetConnection() != nil {
		t.Fatal("refused with a connection")
	}
	if users := usersOf(t, att); len(users) != 0 {
		t.Fatalf("the refused Publish left %v", users)
	}
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}
	_, err = publish(t, rt, publishReq(newAttachmentID(), id, 3, active))
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "a Publish after the incident")
}

// TestAnIncidentDuringAPromoteRefusesIt: the same for a Promote, whose target
// has its credential already. It is refused, the target's user may only read
// again, and the Promote after the incident is settled succeeds.
func TestAnIncidentDuringAPromoteRefusesIt(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	ackOpenLater(t, rt)
	id, src, tgt, fenced := newReadyVolume(t, rt), newAttachmentID(), newAttachmentID(), newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	releaseLater(t, rt, fenced)
	if _, err := publish(t, rt, publishReq(src, id, 1, active)); err != nil {
		t.Fatal(err)
	}
	inUseTarget(t, rt, tgt, id, 2)
	if err := unpublish(rt, src, id); err != nil {
		t.Fatal(err)
	}
	const host = "192.0.2.140"
	fence(t, rt, fenced, "HostLost", host)
	caps := func() string {
		u, err := rt.cluster.user("client." + rbdconn.User(tgt, 1))
		if err != nil || u == nil {
			t.Fatalf("the target's user: %v", err)
		}
		return u.caps["osd"]
	}
	readOnly := caps()
	rt.granting = func() {
		blocklistRm(t, host)
		if _, _, err := other.audit(t.Context()); err != nil {
			t.Errorf("the audit during the Promote: %v", err)
		}
	}
	_, err := rt.Promote(t.Context(), promoteReq(tgt, id, 2))
	rt.granting = nil
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "a Promote during whose grant the incident was recorded")
	if got := caps(); got != readOnly {
		t.Fatalf("the refused Promote left the target's caps %q, want %q", got, readOnly)
	}
	acknowledge(t, rt, openIncidentOf(t, rt, "range "+host+"/32").ID)
	if _, err := rt.Promote(t.Context(), promoteReq(tgt, id, 2)); err != nil {
		t.Fatalf("the Promote once the incident is acknowledged: %v", err)
	}
	if caps() == readOnly {
		t.Fatal("the promoted target may only read")
	}
}

// TestPromoteRefusedWhileFenceIntegrityIsNotHealthy (G1): while an
// incident touching the pool is open, a Promote (a new writer made
// active) and a Publish of a new attachment are refused, non-transient,
// whichever volume the incident names: the scope is the pool. So are the
// Publish and AuthorizeHost of the running workload, repeated (core does so
// on every resync), which takes nothing from it: its client writes on
// (TestAnIncidentRevokesUnusedCredentials). Cleanup and fencing
// stay available: Unpublish, a Fence of another volume. Once
// acknowledged, the Promote succeeds.
func TestPromoteRefusedWhileFenceIntegrityIsNotHealthy(t *testing.T) {
	rt := newRuntime(t)
	ackOpenLater(t, rt)
	id, a, b := newReadyVolume(t, rt), newAttachmentID(), newAttachmentID()
	releaseLater(t, rt, id)
	if _, err := publish(t, rt, publishReq(a, id, 1, active)); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(t, rt, publishReq(b, id, 2, target)); err != nil {
		t.Fatal(err)
	}
	// Else it is RELEASE_REQUIRED before anything is granted.
	if err := unpublish(rt, a, id); err != nil {
		t.Fatal(err)
	}
	a = newAttachmentID()
	running := newReadyVolume(t, rt)
	if _, err := publish(t, rt, publishReq(a, running, 1, active)); err != nil {
		t.Fatal(err)
	}
	fenced := newReadyVolume(t, rt)
	releaseLater(t, rt, fenced)
	const host = "192.0.2.92"
	key := "range " + host + "/32"
	fence(t, rt, fenced, "HostLost", host)
	rt.beforeGrant = func() error {
		monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
		return nil
	}
	promote := func() error {
		_, err := rt.Promote(t.Context(), promoteReq(b, id, 2))
		return err
	}
	expectReason(t, promote(), eristatus.ReasonIntegrityIncident, "a Promote after an owed entry's removal")
	rt.beforeGrant = nil
	in := openIncidentOf(t, rt, key)
	if !slices.Equal(in.Volumes, []string{fenced}) {
		t.Fatalf("incident %+v, want it of volume %s", in, fenced)
	}
	expectReason(t, promote(), eristatus.ReasonIntegrityIncident, "a Promote while the incident is open")

	_, err := rt.Publish(t.Context(), publishReq(a, running, 1, active))
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "the running workload's Publish again while the incident is open")
	expectAuthorizationRefused(t, rt, publishReq(a, running, 1, active), "the running workload's while the incident is open")
	other := newReadyVolume(t, rt)
	releaseLater(t, rt, other)
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: other, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{"192.0.2.93"}}); err != nil {
		t.Fatalf("a Fence of another volume while the incident is open: %v", err)
	}
	c := newAttachmentID()
	_, err = publish(t, rt, publishReq(c, other, 2, active))
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "a Publish of another volume while the incident is open")
	if err := unpublish(rt, c, other); err != nil {
		t.Fatalf("an Unpublish of the refused attachment while the incident is open: %v", err)
	}

	acknowledge(t, rt, in.ID)
	if err := promote(); err != nil {
		t.Fatalf("the Promote once the incident is acknowledged: %v", err)
	}
	if err := unpublish(rt, a, id); err != nil {
		t.Fatalf("the superseded holder's Unpublish: %v", err)
	}
}

// TestLostFenceRecord (G2), on a cluster of its own: the record is
// written before the claim, so a claimed cluster without a valid record
// lost it. Deleted (or emptied, or overwritten), it never reads as an
// empty record: FenceIntegrityHealthy is False (FenceRecordLost), the
// audit and every Fence fail, every new access is refused, while
// Unpublish still works. A restarted provider does not write it anew.
// Only an operator re-establishes it: the lost bytes are preserved, every
// entry listed until 2106 is adopted, and a record-lost incident keeps
// new access refused until it is acknowledged, and new access to every
// volume the pool held then until an operator resolves it (FI5).
func TestLostFenceRecord(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	c, err := cephtest.StartWith(ctx, cephtest.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	cfg := testConfig(t)
	cfg.ConfPath, cfg.KeyringPath, cfg.Pool = c.ConfPath, c.KeyringPath, c.Pool
	integrity := make(chan FenceIntegrity, 16)
	cfg.FenceIntegrity = func(fi FenceIntegrity) { integrity <- fi }
	rt := newRuntimeWith(t, cfg)
	expectLost := func(rt *Runtime, when string) {
		t.Helper()
		fi, err := rt.FenceIntegrity(t.Context())
		if err != nil || fi.Healthy || fi.Reason != ReasonFenceRecordLost {
			t.Fatalf("FenceIntegrity %s: %+v, %v; want False (%s)", when, fi, err, ReasonFenceRecordLost)
		}
	}
	// Never lost: the first provider wrote it.
	if fi, err := rt.FenceIntegrity(t.Context()); err != nil || !fi.Healthy {
		t.Fatalf("FenceIntegrity of a new cluster: %+v, %v; want True", fi, err)
	}
	h, err := rt.cluster.fenceHome()
	if err != nil {
		t.Fatal(err)
	}
	record := func(f func(*ioContext) error) {
		t.Helper()
		io, err := rt.cluster.homeIOCtx(h)
		if err != nil {
			t.Fatal(err)
		}
		defer io.Destroy()
		if err := f(io); err != nil {
			t.Fatal(err)
		}
	}

	// Not deleted at the end: the cluster goes with the test.
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	const host = "192.0.2.94"
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{host}}); err != nil {
		t.Fatal(err)
	}
	a := newAttachmentID()
	if _, err := publish(t, rt, publishReq(a, id, 2, active)); err != nil {
		t.Fatal(err)
	}

	record(func(io *ioContext) error { return io.Delete(h.oid) })
	expectLost(rt, "after the record's deletion")
	if _, err := rt.AuditFences(t.Context()); !errors.Is(err, errRecordLost) {
		t.Fatalf("an audit of a lost record: %v, want errRecordLost", err)
	}
	_, err = rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{"192.0.2.95"}})
	expectReason(t, err, eristatus.ReasonUnsupported, "a Fence while the record is lost")
	if err := unpublish(rt, a, id); err != nil {
		t.Fatalf("an Unpublish while the record is lost: %v", err)
	}
	_, err = publish(t, rt, publishReq(newAttachmentID(), id, 3, active))
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "a Publish while the record is lost")

	// Restarted, the provider leaves it lost, and says so.
	rt.Close()
	for len(integrity) > 0 {
		<-integrity
	}
	cfg.FenceAuditInterval = time.Hour
	rt = newRuntimeWith(t, cfg)
	select {
	case fi := <-integrity:
		if fi.Healthy || fi.Reason != ReasonFenceRecordLost {
			t.Fatalf("the restarted provider's audit handed %+v, want False (%s)", fi, ReasonFenceRecordLost)
		}
	case <-time.After(time.Minute):
		t.Fatal("the restarted provider's audit handed no FenceIntegrity")
	}
	expectLost(rt, "after a restart")
	// Overwritten with something else: still lost, and preserved.
	record(func(io *ioContext) error { return io.WriteFull(h.oid, []byte("not a record")) })
	expectLost(rt, "after the record was overwritten")

	adm, err := NewAdmin(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	if fi, err := adm.FenceIntegrity(t.Context()); err != nil || fi.Reason != ReasonFenceRecordLost {
		t.Fatalf("the operator's FenceIntegrity: %+v, %v", fi, err)
	}
	if _, err := adm.ReestablishRecord(t.Context(), " "); !errors.Is(err, errReestablish) {
		t.Fatalf("a re-establishment without a note: %v, want it refused", err)
	}
	got, err := adm.ReestablishRecord(t.Context(), "record deleted by the test; hosts verified")
	if err != nil {
		t.Fatal(err)
	}
	key := "range " + host + "/32"
	if !slices.Contains(got.Entries, key) || got.Incident.Kind != IncidentRecordLost || got.Preserved == "" {
		t.Fatalf("re-established %+v, want %s adopted, a record-lost incident, the lost bytes preserved", got, key)
	}
	record(func(io *ioContext) error {
		b := make([]byte, 64)
		n, err := io.Read(got.Preserved, b, 0)
		if err == nil && string(b[:n]) != "not a record" {
			t.Errorf("the preserved record holds %q", b[:n])
		}
		return err
	})
	if _, err := adm.ReestablishRecord(t.Context(), "again"); !errors.Is(err, errReestablish) {
		t.Fatalf("a re-establishment of a valid record: %v, want it refused", err)
	}
	fi, err := rt.FenceIntegrity(t.Context())
	if err != nil || fi.Healthy || fi.Reason != ReasonFenceIncident || len(fi.Open) != 1 || fi.Open[0].ID != got.Incident.ID {
		t.Fatalf("FenceIntegrity once re-established: %+v, %v; want False with the record-lost incident open", fi, err)
	}
	_, err = publish(t, rt, publishReq(newAttachmentID(), id, 3, active))
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "a Publish before the record-lost incident is acknowledged")
	// It implicates every volume the pool held: the re-establishment
	// enumerated this pool's at once. A volume made after is not.
	if !got.Incident.AllVolumes || !slices.Contains(got.Incident.Unresolved, id) {
		t.Fatalf("the record-lost incident %+v does not implicate %s", got.Incident, id)
	}
	fresh := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(fresh, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}

	if _, err := adm.ResolveVolumeIntegrity(t.Context(), VolumeResolve{Incident: got.Incident.ID, Volumes: []string{id}, By: "the test", Note: "early"}); !errors.Is(err, errResolve) {
		t.Fatalf("a resolution before the fence acknowledgement: %v, want it refused", err)
	}
	if _, err := adm.AcknowledgeIncident(t.Context(), []string{got.Incident.ID}, "every fenced client verified cut off by the test"); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(t, rt, publishReq(newAttachmentID(), fresh, 1, active)); err != nil {
		t.Fatalf("a Publish of a volume made after the record-lost incident, once acknowledged: %v", err)
	}
	_, err = publish(t, rt, publishReq(newAttachmentID(), id, 3, active))
	expectVolumeRefused(t, err, "a Publish of a volume the record-lost incident implicates, once acknowledged")
	if _, err := adm.ResolveVolumeIntegrity(t.Context(), VolumeResolve{Incident: got.Incident.ID, Volumes: []string{fresh}, By: "the test", Note: "n"}); !errors.Is(err, errResolve) {
		t.Fatalf("a resolution of a volume the incident does not implicate: %v, want it refused", err)
	}
	if _, err := adm.ResolveVolumeIntegrity(t.Context(), VolumeResolve{Incident: got.Incident.ID, Volumes: []string{id}, By: "the test", Note: "data checked by the test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(t, rt, publishReq(newAttachmentID(), id, 3, active)); err != nil {
		t.Fatalf("a Publish once the record-lost incident is acknowledged and the volume resolved: %v", err)
	}
	// The adopted fence stays until released on evidence.
	obs, seq, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var adopted []string
	for _, o := range obs {
		if o.Entry == key && o.Holder == holderRecovered && o.Installed {
			adopted = append(adopted, o.ID)
		}
	}
	if len(adopted) != 1 {
		t.Fatalf("obligations %+v, want the adopted one of %s", obs, key)
	}
	if _, err := rt.ReleaseFence(t.Context(), FenceRelease{Obligations: adopted, AsOf: seq, Evidence: EvidenceUnmapped, Note: "test"}); !errors.Is(err, errRelease) {
		t.Fatalf("an adopted obligation released as unmapped: %v, want it refused", err)
	}
	if _, err := rt.ReleaseFence(t.Context(), FenceRelease{Obligations: adopted, AsOf: seq, Evidence: EvidencePhysicallyFenced, Note: "test"}); err != nil {
		t.Fatal(err)
	}
}

// expectVolumeRefused checks that err refuses new access to a volume for
// its integrity (VolumeIntegrityUnresolved), not transient.
func expectVolumeRefused(t testing.TB, err error, what string) {
	t.Helper()
	expectReason(t, err, eristatus.ReasonIntegrityIncident, what)
	if !strings.Contains(err.Error(), ReasonVolumeIntegrityUnresolved) {
		t.Fatalf("%s: %v, want it refused as %s", what, err, ReasonVolumeIntegrityUnresolved)
	}
}

// resolveVolume resolves vols for incident, as an operator.
func resolveVolume(t testing.TB, rt *Runtime, incident string, vols ...string) {
	t.Helper()
	if _, err := rt.ResolveVolumeIntegrity(t.Context(), VolumeResolve{Incident: incident, Volumes: vols, By: "the test", Note: "data checked by the test"}); err != nil {
		t.Fatal(err)
	}
}

// removedEntryIncident fences volume id's lost host, removes its range
// out of band, and returns the incident the audit opens.
func removedEntryIncident(t testing.TB, rt *Runtime, id, host string) FenceIncident {
	t.Helper()
	fence(t, rt, id, "HostLost", host)
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
	in := auditFor(t, rt, "range "+host+"/32")
	if in.ID == "" || !slices.Equal(in.Volumes, []string{id}) || in.AllVolumes {
		t.Fatalf("incident %+v, want one of volume %s only", in, id)
	}
	return in
}

// inUseTarget publishes att as a migration target of volume id, with a
// client that uses its credential, as a staged target's does: an incident
// leaves it (revokeUnused).
func inUseTarget(t *testing.T, rt *Runtime, att, id string, epoch int64) {
	t.Helper()
	pub, err := publish(t, rt, publishReq(att, id, epoch, target))
	if err != nil {
		t.Fatal(err)
	}
	user, key, _ := strings.Cut(string(pub.GetConnection().GetCredential()), ":")
	conn, err := cephtest.Shared(t).ConnectAs(user, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
}

// TestFenceAcknowledgementLeavesVolumesRestricted (G3, FI5; mutation
// (bf)): the fence acknowledgement of an incident restores the pool's
// FenceIntegrityHealthy, never the restriction of the volume the
// incident implicates. Until an operator resolves it, naming the
// incident, new access to the volume (a Publish that makes a user, a
// Promote) is refused, non-transient, while the pool's other volumes
// stay publishable, and the volume's running workload, Unpublish and
// Fence are left alone. The resolution is refused before the fence
// acknowledgement, and for another incident's volume; it is recorded with
// who, when and what was checked.
func TestFenceAcknowledgementLeavesVolumesRestricted(t *testing.T) {
	rt := newRuntime(t)
	ackOpenLater(t, rt)
	v, w := newReadyVolume(t, rt), newReadyVolume(t, rt)
	releaseLater(t, rt, v)
	releaseLater(t, rt, w)
	a, b := newAttachmentID(), newAttachmentID()
	if _, err := publish(t, rt, publishReq(a, v, 2, active)); err != nil {
		t.Fatal(err)
	}
	inUseTarget(t, rt, b, v, 3)
	in := removedEntryIncident(t, rt, v, "192.0.2.96")
	resolve := func(incident, vol string) error {
		_, err := rt.ResolveVolumeIntegrity(t.Context(), VolumeResolve{Incident: incident, Volumes: []string{vol}, By: "alice", Note: "fsck clean, application checks passed"})
		return err
	}
	if err := resolve(in.ID, v); !errors.Is(err, errResolve) {
		t.Fatalf("a resolution before the fence acknowledgement: %v, want it refused", err)
	}

	acknowledge(t, rt, in.ID)
	fi, err := rt.FenceIntegrity(t.Context())
	if err != nil || slices.ContainsFunc(fi.Open, func(i FenceIncident) bool { return i.ID == in.ID }) || !slices.Contains(fi.Unresolved, v) {
		t.Fatalf("FenceIntegrity after the fence acknowledgement: %+v, %v; want the incident closed and %s unresolved", fi, err, v)
	}
	vi, err := rt.VolumeIntegrity(t.Context(), v)
	if err != nil || vi.Healthy || vi.Reason != ReasonVolumeIntegrityUnresolved || !slices.Equal(vi.Incidents, []string{in.ID}) {
		t.Fatalf("VolumeIntegrity of %s after the fence acknowledgement: %+v, %v; want False (%s) by %s", v, vi, err, ReasonVolumeIntegrityUnresolved, in.ID)
	}
	c := newAttachmentID()
	_, err = publish(t, rt, publishReq(c, v, 4, active))
	expectVolumeRefused(t, err, "a new attachment's Publish of the restricted volume")
	if cephtest.Shared(t).UserExists(t, rbdconn.User(c, 1)) {
		t.Fatalf("the refused Publish made client.%s", rbdconn.User(c, 1))
	}
	promote := func() error {
		_, err := rt.Promote(t.Context(), promoteReq(b, v, 3))
		return err
	}
	expectVolumeRefused(t, promote(), "a Promote of the restricted volume")

	// The pool's other volumes, the running workload, cleanup.
	if _, err := publish(t, rt, publishReq(newAttachmentID(), w, 1, active)); err != nil {
		t.Fatalf("a Publish of another volume of the pool: %v", err)
	}
	_, err = rt.Publish(t.Context(), publishReq(a, v, 2, active))
	expectVolumeRefused(t, err, "the running workload's Publish again")
	if err := unpublish(rt, c, v); err != nil {
		t.Fatalf("an Unpublish of the refused attachment: %v", err)
	}
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: v, UpToEpoch: 1, Reason: "Manual"}); err != nil {
		t.Fatalf("a Fence of the restricted volume: %v", err)
	}

	// A resolution names the incident that implicates the volume.
	other := removedEntryIncident(t, rt, w, "192.0.2.97")
	acknowledge(t, rt, other.ID)
	if err := resolve(other.ID, v); !errors.Is(err, errResolve) {
		t.Fatalf("a resolution of %s naming %s's incident: %v, want it refused", v, w, err)
	}
	expectVolumeRefused(t, promote(), "a Promote after a refused resolution")
	if err := resolve(in.ID, v); err != nil {
		t.Fatal(err)
	}
	if err := unpublish(rt, a, v); err != nil {
		t.Fatalf("the running workload's Unpublish: %v", err)
	}
	if err := promote(); err != nil {
		t.Fatalf("the Promote once the volume is resolved: %v", err)
	}
	if err := unpublish(rt, b, v); err != nil {
		t.Fatalf("the promoted holder's Unpublish: %v", err)
	}
	if _, err := publish(t, rt, publishReq(newAttachmentID(), v, 4, active)); err != nil {
		t.Fatalf("the Publish once the volume is resolved: %v", err)
	}
	if err := resolve(in.ID, v); !errors.Is(err, errResolve) {
		t.Fatalf("a second resolution: %v, want it refused", err)
	}
	rs, err := rt.VolumeRestrictions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(rs, func(r VolumeRestriction) bool { return r.Volume == v && r.Incident == in.ID })
	if i < 0 || rs[i].Resolved == nil || rs[i].Resolved.By != "alice" || rs[i].Resolved.Note != "fsck clean, application checks passed" || rs[i].Resolved.At.IsZero() || !rs[i].FenceAcknowledged {
		t.Fatalf("the restrictions %+v do not record %s's resolution", rs, v)
	}
	resolveVolume(t, rt, other.ID, w)
}

// TestVolumeRestrictionRaisedBeforeTheGrant (FI3, FI5): an AuthorizeHost (or a
// Promote) that has decided to grant is refused when, before its grant,
// an incident implicating the volume is opened and its fence acknowledged
// at once: the pool's integrity holds again at the grant, the volume's
// does not, and the grant reads it from the record. No user is made.
func TestVolumeRestrictionRaisedBeforeTheGrant(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	ackOpenLater(t, rt)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.98"
	key := "range " + host + "/32"
	fence(t, rt, id, "HostLost", host)
	b, c := newAttachmentID(), publishReq(newAttachmentID(), id, 2, active)
	if _, err := rt.Publish(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	inUseTarget(t, rt, b, id, 3)
	var raised []string
	rt.beforeGrant = func() error {
		monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
		res, _, err := other.audit(t.Context()) // under this call's lock of the volume
		if err != nil {
			return err
		}
		for _, i := range res.incidents {
			if i.Entry == key {
				raised = append(raised, i.ID)
			}
		}
		_, err = other.AcknowledgeIncident(t.Context(), raised[len(raised)-1:], "fence restored by the test")
		return err
	}
	_, err := rt.AuthorizeHost(t.Context(), bindReq(c))
	expectVolumeRefused(t, err, "an AuthorizeHost whose volume was restricted before its grant")
	if users := usersOf(t, c.GetAttachmentId()); len(users) != 0 {
		t.Fatalf("the refused AuthorizeHost made %v", users)
	}
	// The Promote needs it gone.
	if err := unpublish(rt, c.GetAttachmentId(), id); err != nil {
		t.Fatal(err)
	}
	_, err = rt.Promote(t.Context(), promoteReq(b, id, 3))
	rt.beforeGrant = nil
	expectVolumeRefused(t, err, "a Promote whose volume was restricted before its grant")
	if len(raised) != 2 {
		t.Fatalf("raised %v, want an incident before each grant", raised)
	}
	if fi, err := rt.FenceIntegrity(t.Context()); err != nil || !fi.Healthy {
		t.Fatalf("FenceIntegrity %+v, %v; want True: the pool's integrity did not refuse the grants", fi, err)
	}
	resolveVolume(t, rt, raised[0], id)
	_, err = rt.Promote(t.Context(), promoteReq(b, id, 3))
	expectVolumeRefused(t, err, "a Promote with one of two incidents resolved")
	resolveVolume(t, rt, raised[1], id)
	if _, err := rt.Promote(t.Context(), promoteReq(b, id, 3)); err != nil {
		t.Fatalf("the Promote once both incidents are resolved: %v", err)
	}
}

// expectAuthorizationRefused checks that the AuthorizeHost of req's binding
// is refused for the open incident, without a credential.
func expectAuthorizationRefused(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.PublishRequest, what string) {
	t.Helper()
	resp, err := rt.AuthorizeHost(t.Context(), bindReq(req))
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "AuthorizeHost of "+what)
	if len(resp.GetCredential()) > 0 {
		t.Fatalf("AuthorizeHost of %s: refused with a credential", what)
	}
}
