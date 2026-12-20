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
// at the grant. Once the incident is acknowledged, the same Publish
// succeeds.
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
					ins, err := other.AuditFences(t.Context())
					if err != nil {
						return err
					}
					opened = ins
				}
				return nil
			}
			att := newAttachmentID()
			_, err := publish(t, rt, publishReq(att, id, c.epoch, active))
			rt.beforeGrant = nil
			expectReason(t, err, eristatus.ReasonUnsupported, "a Publish whose grant follows an owed entry's removal")
			if !strings.Contains(err.Error(), "new access refused") {
				t.Fatalf("the refusal %v does not say why", err)
			}
			if cephtest.Shared(t).UserExists(t, rbdconn.User(att)) {
				t.Fatalf("the refused Publish made client.%s", rbdconn.User(att))
			}
			in := openIncidentOf(t, rt, key)
			if c.audit && !slices.ContainsFunc(opened, func(i FenceIncident) bool { return i.ID == in.ID }) {
				t.Fatalf("the open incident %+v is not the other provider's %+v", in, opened)
			}
			if until := listedUntil(t)[host+":0/32"]; until.Unix() != cephLatest.Unix() {
				t.Fatalf("the range is listed until %v, want it reinstalled", until)
			}
			acknowledge(t, rt, in.ID)
			if _, err := publish(t, rt, publishReq(att, id, c.epoch, active)); err != nil {
				t.Fatalf("the Publish once the incident is acknowledged: %v", err)
			}
			if err := unpublish(rt, att, id); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestAnIncidentWaitsForAGrantInFlight (G1): the check and the grant hold
// the fence record's lock together. An audit that finds an owed entry
// removed while a Publish is between its check and its grant waits for
// the grant: its incident is recorded after the access was given (like a
// running workload's), never between the check and the grant. The next
// Publish is refused.
func TestAnIncidentWaitsForAGrantInFlight(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	ackOpenLater(t, rt)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.91"
	key := "range " + host + "/32"
	fence(t, rt, id, "HostLost", host)

	audited := make(chan []FenceIncident, 1)
	waited := false
	rt.granting = func() {
		monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
		go func() {
			ins, err := other.AuditFences(context.Background())
			if err != nil {
				t.Errorf("the concurrent audit: %v", err)
			}
			audited <- ins
		}()
		select {
		case <-audited:
			t.Error("the audit recorded its incident between the integrity check and the grant")
		case <-time.After(3 * time.Second):
			waited = true
		}
	}
	att := newAttachmentID()
	if _, err := publish(t, rt, publishReq(att, id, 2, active)); err != nil {
		t.Fatalf("the Publish whose check preceded the removal: %v", err)
	}
	rt.granting = nil
	if !waited {
		t.FailNow()
	}
	var ins []FenceIncident
	select {
	case ins = <-audited:
	case <-time.After(time.Minute):
		t.Fatal("the audit did not finish after the grant")
	}
	if !slices.ContainsFunc(ins, func(i FenceIncident) bool { return i.Entry == key }) {
		t.Fatalf("the audit after the grant opened %+v, want an incident of %s", ins, key)
	}
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}
	_, err := publish(t, rt, publishReq(newAttachmentID(), id, 3, active))
	expectReason(t, err, eristatus.ReasonUnsupported, "a Publish after the incident")
}

// TestPromoteRefusedWhileFenceIntegrityIsNotHealthy (G1): while an
// incident touching the pool is open, a Promote (a new writer made
// active) and a Publish of a new attachment are refused, non-transient,
// whichever volume the incident names: the scope is the pool. The
// running workload is undisturbed: its attachment, published already, is
// published again (core does so on every resync). Cleanup and fencing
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
		_, err := rt.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{AttachmentId: b, VolumeId: id, Epoch: 2})
		return err
	}
	expectReason(t, promote(), eristatus.ReasonUnsupported, "a Promote after an owed entry's removal")
	rt.beforeGrant = nil
	in := openIncidentOf(t, rt, key)
	if !slices.Equal(in.Volumes, []string{fenced}) {
		t.Fatalf("incident %+v, want it of volume %s", in, fenced)
	}
	expectReason(t, promote(), eristatus.ReasonUnsupported, "a Promote while the incident is open")

	if _, err := rt.Publish(t.Context(), publishReq(a, id, 1, active)); err != nil {
		t.Fatalf("the running workload's Publish again while the incident is open: %v", err)
	}
	other := newReadyVolume(t, rt)
	releaseLater(t, rt, other)
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: other, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{"192.0.2.93"}}); err != nil {
		t.Fatalf("a Fence of another volume while the incident is open: %v", err)
	}
	c := newAttachmentID()
	_, err := publish(t, rt, publishReq(c, other, 2, active))
	expectReason(t, err, eristatus.ReasonUnsupported, "a Publish of another volume while the incident is open")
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
// new access refused until it is acknowledged.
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
	expectReason(t, err, eristatus.ReasonUnsupported, "a Publish while the record is lost")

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
	expectReason(t, err, eristatus.ReasonUnsupported, "a Publish before the record-lost incident is acknowledged")

	if _, err := adm.AcknowledgeIncident(t.Context(), []string{got.Incident.ID}, "every fenced client verified cut off by the test"); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(t, rt, publishReq(newAttachmentID(), id, 3, active)); err != nil {
		t.Fatalf("a Publish once the record-lost incident is acknowledged: %v", err)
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
