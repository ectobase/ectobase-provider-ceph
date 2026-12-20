// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// listedUntil returns every OSD blocklist entry, addresses and ranges,
// as Ceph prints it, with its expiry.
func listedUntil(t testing.TB) map[string]time.Time {
	t.Helper()
	out, info, err := cephtest.Shared(t).Admin(t).MonCommand([]byte(`{"prefix":"osd blocklist ls","format":"json"}`))
	if err != nil {
		t.Fatalf("osd blocklist ls: %v (%s)", err, info)
	}
	dec := json.NewDecoder(bytes.NewReader(out))
	all := map[string]time.Time{}
	for {
		var entries []struct {
			Addr  string `json:"addr"`
			Range string `json:"range"`
			Until string `json:"until"`
		}
		if err := dec.Decode(&entries); err == io.EOF {
			return all
		} else if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			until, err := time.Parse("2006-01-02T15:04:05.999999-0700", strings.TrimSpace(e.Until))
			if err != nil {
				t.Fatalf("the expiry %q: %v", e.Until, err)
			}
			all[e.Addr+e.Range] = until
		}
	}
}

// TestFenceEntriesLastUntil2106: every entry a Fence adds, a fenced
// holder's sessions and watch and a lost host's range, is listed with the
// latest expiry Ceph can represent: a krbd client has no blocklist latch
// and writes again once its entry is gone.
func TestFenceEntriesLastUntil2106(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	att, key := publishKey(t, rt, id, 1)
	img, err := openAs(t, att, key, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ws, err := rt.cluster.watchers(ioctx.IOContext)
	if err != nil || len(ws) != 1 {
		t.Fatalf("watchers = %v, %v; want the holder's one", ws, err)
	}
	host := "192.0.2.61"
	releaseLater(t, rt, id)
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{host}}); err != nil {
		t.Fatal(err)
	}
	listed := listedUntil(t)
	for _, entry := range []string{bareAddr(ws[0].Addr), host + ":0/32"} {
		until, ok := listed[entry]
		if !ok {
			t.Fatalf("%s is not blocklisted: %v", entry, listed)
		}
		if until.Unix() != cephLatest.Unix() {
			t.Errorf("%s is blocklisted until %v, want %v", entry, until.UTC(), cephLatest.UTC())
		}
	}
}

// TestFenceEntriesAreObligations: the entries of
// TestFenceEntriesLastUntil2106 are recorded as obligations, one per entry,
// each with an id of its own: the holder's on its client's address, the
// lost host's on its range. A repeated Fence records none again.
func TestFenceEntriesAreObligations(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	att, key := publishKey(t, rt, id, 1)
	addr := openClient(t, rt, att, key, id)
	releaseLater(t, rt, id)
	fence(t, rt, id, "HostLost", "192.0.2.67")
	fence(t, rt, id, "HostLost", "192.0.2.67")
	obs := obligationsOf(t, rt, id)
	want := map[string]string{
		attachmentHolder(att): mustKey(t, false, addr),
		"host/192.0.2.67":     "range 192.0.2.67/32",
	}
	if len(obs) != len(want) {
		t.Fatalf("obligations %+v, want %v", obs, want)
	}
	ids := map[string]bool{}
	for _, o := range obs {
		ids[o.ID] = true
		if o.Entry != want[o.Holder] || !o.Installed || o.Reason != "HostLost" || o.Pool != rt.cfg.Pool || o.UpTo != 1 ||
			o.Until == nil || o.Until.Unix() != cephLatest.Unix() {
			t.Errorf("obligation %+v, want entry %s, installed until 2106, reason HostLost, pool %s, up to 1", o, want[o.Holder], rt.cfg.Pool)
		}
	}
	if len(ids) != len(obs) {
		t.Fatalf("obligation ids are not unique: %+v", obs)
	}
}

// TestFenceObligationsOutliveEverythingButARelease: Unfence, Unpublish,
// DeleteVolume and a restart of the provider release nothing; the
// entries stay listed until 2106.
func TestFenceObligationsOutliveEverythingButARelease(t *testing.T) {
	cfg := testConfig(t)
	rt, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	att, key := publishKey(t, rt, id, 1)
	addr := openClient(t, rt, att, key, id)
	releaseLater(t, rt, id)
	fence(t, rt, id, "Manual")
	if _, err := rt.Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id}); err != nil {
		t.Fatal(err)
	}
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatal(err)
	}
	rt.Close()

	var incidents []FenceIncident
	cfg.FenceAuditInterval = time.Hour
	cfg.FenceIncident = func(i FenceIncident) { incidents = append(incidents, i) }
	again := newRuntimeWith(t, cfg)
	if obs := obligationsOf(t, again, id); len(obs) != 1 || obs[0].Holder != attachmentHolder(att) {
		t.Fatalf("obligations after Unfence, Unpublish, DeleteVolume and a restart: %+v", obs)
	}
	if until, ok := listedUntil(t)[bareAddr(addr)]; !ok || until.Unix() != cephLatest.Unix() {
		t.Fatalf("%s is listed until %v (%v), want %v", addr, until, ok, cephLatest)
	}
	again.Close()
	for _, i := range incidents {
		if slices.Contains(i.Volumes, id) {
			t.Fatalf("an incident after a clean restart: %s", i.Message())
		}
	}
}

// TestReleaseOnEvidenceOnly: a release names standing obligations by id,
// the record's seq it listed them at, a known evidence, a note, an
// evidence that fits each obligation, and, for an attachment's, its user
// gone; then it removes the entry.
func TestReleaseOnEvidenceOnly(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	att, key := publishKey(t, rt, id, 1)
	addr := openClient(t, rt, att, key, id)
	releaseLater(t, rt, id)
	fence(t, rt, id, "HostLost", "192.0.2.68")
	held := obligationOf(t, rt, id, attachmentHolder(att))
	host := obligationOf(t, rt, id, "host/192.0.2.68")
	_, seq, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	refuse := func(rel FenceRelease, what string) {
		t.Helper()
		if _, err := rt.ReleaseFence(t.Context(), rel); !errors.Is(err, errRelease) {
			t.Fatalf("a release %s: %v, want it refused", what, err)
		}
	}
	for _, ev := range []Evidence{"", "user-deleted", "host-deleted", "lease-expired", "expired", "host-ready"} {
		refuse(FenceRelease{Obligations: []string{held.ID}, AsOf: seq, Evidence: ev, Note: "n"}, "on "+string(ev))
	}
	refuse(FenceRelease{Obligations: []string{held.ID}, AsOf: seq, Evidence: EvidenceUnmapped}, "without a note")
	refuse(FenceRelease{Obligations: []string{held.ID}, Evidence: EvidenceUnmapped, Note: "n"}, "without the seq it was listed at")
	refuse(FenceRelease{Obligations: []string{held.ID}, AsOf: seq + 1000, Evidence: EvidenceUnmapped, Note: "n"}, "as of a seq the record has not reached")
	refuse(FenceRelease{Obligations: []string{host.ID}, AsOf: seq, Evidence: EvidenceUnmapped, Note: "n"}, "of a host on an unmap")
	refuse(FenceRelease{Obligations: []string{"1-nobody"}, AsOf: seq, Evidence: EvidenceUnmapped, Note: "n"}, "of no obligation")
	refuse(FenceRelease{AsOf: seq, Evidence: EvidenceUnmapped, Note: "n"}, "naming no obligation")
	// Its credentials exist again: not revoked.
	c.NewUser(t, rbdconn.User(att), id)
	refuse(FenceRelease{Obligations: []string{held.ID}, AsOf: seq, Evidence: EvidenceUnmapped, Note: "n"}, "while the attachment's user exists")
	refuse(FenceRelease{Obligations: []string{held.ID}, AsOf: seq, Evidence: EvidenceRebooted, Note: "n"}, "on a reboot while the attachment's user exists")
	if err := c.RemoveUser(rbdconn.User(att)); err != nil {
		t.Fatal(err)
	}
	if _, ok := listedUntil(t)[bareAddr(addr)]; !ok {
		t.Fatal("a refused release removed the entry")
	}
	got, err := rt.ReleaseFence(t.Context(), FenceRelease{Obligations: []string{held.ID}, AsOf: seq, Evidence: EvidenceUnmapped, Note: "unmapped on host A, verified by the test"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Obligations, []string{held.ID}) || !slices.Equal(got.Removed, []string{mustKey(t, false, addr)}) {
		t.Fatalf("released %+v, want %s and its entry", got, held.ID)
	}
	if _, ok := listedUntil(t)[bareAddr(addr)]; ok {
		t.Fatal("the released entry is still listed")
	}
	if _, ok := listedUntil(t)["192.0.2.68:0/32"]; !ok {
		t.Fatal("the release of the attachment's obligation removed the host's range")
	}
	refuse(FenceRelease{Obligations: []string{held.ID}, AsOf: seq, Evidence: EvidenceUnmapped, Note: "n"}, "of an obligation released already")
}

// TestSharedRangeIsReferenceCounted: two volumes of one lost host share
// its range, each by an obligation of its own; releasing one keeps the
// range for the other.
func TestSharedRangeIsReferenceCounted(t *testing.T) {
	rt := newRuntime(t)
	a, b := newReadyVolume(t, rt), newReadyVolume(t, rt)
	releaseLater(t, rt, a)
	releaseLater(t, rt, b)
	const host, rng = "192.0.2.69", "range 192.0.2.69/32"
	fence(t, rt, a, "HostLost", host)
	fence(t, rt, b, "HostLost", host)
	fence(t, rt, a, "HostLost", host)
	oa, ob := obligationOf(t, rt, a, "host/"+host), obligationOf(t, rt, b, "host/"+host)
	if !slices.Equal(oa.SharedWith, []string{ob.ID}) || !slices.Equal(ob.SharedWith, []string{oa.ID}) {
		t.Fatalf("obligations %+v and %+v, want each sharing %s with the other", oa, ob, rng)
	}
	_, seq, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	rel := FenceRelease{Obligations: []string{oa.ID}, AsOf: seq, Evidence: EvidenceRebooted, Note: "host rebooted, verified by the test"}
	got, err := rt.ReleaseFence(t.Context(), rel)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Removed) != 0 || !slices.Equal(got.Kept, []string{rng}) {
		t.Fatalf("the first release %+v, want the range kept", got)
	}
	if _, ok := listedUntil(t)[host+":0/32"]; !ok {
		t.Fatal("releasing one volume's obligation removed the range the other's needs")
	}
	rel.Obligations = []string{ob.ID}
	if got, err = rt.ReleaseFence(t.Context(), rel); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Removed, []string{rng}) {
		t.Fatalf("the last release %+v, want the range removed", got)
	}
	if _, ok := listedUntil(t)[host+":0/32"]; ok {
		t.Fatal("the range is still listed after its last release")
	}
}

// TestStaleReleaseCannotUnfenceANewerFence (F3): two fences of the same
// entry (one lost host's range, by Fences of the same volume and holder at
// up_to 1 and 2) are two obligations with ids of their own. A release of
// the older one, on evidence gathered before the newer fence (as of the
// seq listed then), is refused, and the entry stays for the newer one;
// listed again, the older alone is released and the entry kept. Raced
// against the newer Fence, a stale release never leaves the newer
// obligation without its entry.
func TestStaleReleaseCannotUnfenceANewerFence(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.77"
	key := "range " + host + "/32"
	newer := func(upTo int64) {
		t.Helper()
		if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: "HostLost", HostAddresses: []string{host}}); err != nil {
			t.Fatal(err)
		}
	}
	newer(1)
	older := obligationOf(t, rt, id, "host/"+host)
	_, seen, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	newer(2)
	obs := obligationsOf(t, rt, id)
	if len(obs) != 2 || obs[0].ID != older.ID || obs[1].Seq <= seen || obs[1].Entry != key {
		t.Fatalf("obligations %+v, want the older %s and a newer one on %s", obs, older.ID, key)
	}
	stale := FenceRelease{Obligations: []string{older.ID}, AsOf: seen, Evidence: EvidenceRebooted, Note: "rebooted, verified before the newer fence"}
	if _, err := rt.ReleaseFence(t.Context(), stale); !errors.Is(err, errRelease) {
		t.Fatalf("a release of the older fence as of %d, before the newer one: %v, want it refused", seen, err)
	}
	if until, ok := listedUntil(t)[host+":0/32"]; !ok || until.Unix() != cephLatest.Unix() {
		t.Fatalf("the entry after a stale release: until %v (%v), want listed until 2106", until, ok)
	}
	if got := obligationsOf(t, rt, id); len(got) != 2 {
		t.Fatalf("a refused release changed the obligations: %+v", got)
	}
	_, now, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	stale.AsOf = now
	got, err := rt.ReleaseFence(t.Context(), stale)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Kept, []string{key}) || len(got.Removed) != 0 {
		t.Fatalf("the older's release %+v, want the entry kept for the newer", got)
	}
	if left := obligationsOf(t, rt, id); len(left) != 1 || left[0].ID != obs[1].ID {
		t.Fatalf("obligations after the older's release %+v, want the newer %s", left, obs[1].ID)
	}
	if _, ok := listedUntil(t)[host+":0/32"]; !ok {
		t.Fatal("releasing the older fence unfenced the newer")
	}

	// Raced: each round, a release of what was listed, and a newer Fence.
	for round := range 5 {
		obs, seq, err := rt.FenceObligations(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var listed []string
		for _, o := range obs {
			if o.Volume == id {
				listed = append(listed, o.ID)
			}
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := rt.ReleaseFence(t.Context(), FenceRelease{Obligations: listed, AsOf: seq, Evidence: EvidenceRebooted, Note: "race"})
			if err != nil && !errors.Is(err, errRelease) {
				t.Errorf("round %d: release: %v", round, err)
			}
		})
		wg.Go(func() {
			if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: int64(round + 3), Reason: "HostLost", HostAddresses: []string{host}}); err != nil {
				t.Errorf("round %d: Fence: %v", round, err)
			}
		})
		wg.Wait()
		mine := obligationsOf(t, rt, id)
		if !slices.ContainsFunc(mine, func(o FenceObligation) bool { return o.UpTo == int64(round+3) }) {
			t.Fatalf("round %d: the newer Fence's obligation is gone: %+v", round, mine)
		}
		if until, ok := listedUntil(t)[host+":0/32"]; !ok || until.Unix() != cephLatest.Unix() {
			t.Fatalf("round %d: the newer Fence's entry: until %v (%v), want listed until 2106", round, until, ok)
		}
	}
}

// TestAuditReportsARemovedOrShortenedEntry: an entry removed out of band,
// or replaced by a shorter one, while its obligation stands, is a
// data-integrity incident: reported (log, Config.FenceIncident) and
// recorded, open until acknowledged. A removed entry is reinstalled. A
// shorter one is never removed (that would unfence its client): it stays
// in force until it lapses, and is added until 2106 then. An
// acknowledgement is refused until the entry is listed until 2106 again,
// and only it closes the incident.
func TestAuditReportsARemovedOrShortenedEntry(t *testing.T) {
	cfg := testConfig(t)
	var incidents []FenceIncident
	cfg.FenceIncident = func(i FenceIncident) { incidents = append(incidents, i) }
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.70"
	fence(t, rt, id, "HostLost", host)
	key := "range " + host + "/32"

	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
	missing := auditFor(t, rt, key)
	if missing.Kind != IncidentMissing || !missing.Reinstalled || !slices.Equal(missing.Volumes, []string{id}) ||
		!slices.Equal(missing.Pools, []string{rt.cfg.Pool}) || !strings.Contains(missing.Message(), "cannot prove") || missing.ID == "" {
		t.Fatalf("incident %+v (%s), want a missing entry, reinstalled", missing, missing.Message())
	}
	if until := listedUntil(t)[host+":0/32"]; until.Unix() != cephLatest.Unix() {
		t.Fatalf("the reinstalled range is listed until %v, want %v", until, cephLatest)
	}
	if again := auditFor(t, rt, key); again.Entry != "" {
		t.Fatalf("a second incident on an entry in place: %+v", again)
	}
	expectOpen(t, rt, missing.ID, true)

	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "add", "addr": host + "/32", "expire": json.Number("8.0")})
	short := listedUntil(t)[host+":0/32"]
	shortened := auditFor(t, rt, key)
	if shortened.Kind != IncidentShortened || shortened.Reinstalled || shortened.Until == nil {
		t.Fatalf("incident %+v, want a shortened entry, not reinstalled", shortened)
	}
	// Never removed to be added again: its client stays cut off.
	if until, ok := listedUntil(t)[host+":0/32"]; !ok || !until.Equal(short) {
		t.Fatalf("the shortened range after the audit: until %v (%v), want it left until %v", until, ok, short)
	}
	if again := auditFor(t, rt, key); again.Entry != "" {
		t.Fatalf("a second incident on a shortened entry: %+v", again)
	}
	if _, err := rt.AcknowledgeIncident(t.Context(), []string{shortened.ID}, "checked by the test"); !errors.Is(err, errAcknowledge) {
		t.Fatalf("an acknowledgement while the entry is shorter: %v, want it refused", err)
	}
	// Lapsed, it is added until 2106.
	reinstalled := false
	for range 60 {
		if _, err := rt.AuditFences(t.Context()); err != nil && !errors.Is(err, errNotEstablished) {
			t.Fatal(err)
		}
		if until := listedUntil(t)[host+":0/32"]; until.Unix() == cephLatest.Unix() {
			reinstalled = true
			break
		}
		time.Sleep(2 * time.Second)
	}
	if !reinstalled {
		t.Fatalf("the shortened range was not added until 2106 after it lapsed: %v", listedUntil(t)[host+":0/32"])
	}
	expectOpen(t, rt, shortened.ID, true)
	if n := countFunc(incidents, func(i FenceIncident) bool { return i.Entry == key }); n != 2 {
		t.Fatalf("Config.FenceIncident got %d incidents of %s, want 2", n, key)
	}
	if _, err := rt.AcknowledgeIncident(t.Context(), []string{missing.ID, shortened.ID}, ""); !errors.Is(err, errAcknowledge) {
		t.Fatalf("an acknowledgement without a note: %v, want it refused", err)
	}
	acked, err := rt.AcknowledgeIncident(t.Context(), []string{missing.ID, shortened.ID}, "volume data checked by the test")
	if err != nil {
		t.Fatal(err)
	}
	if len(acked) != 2 || !acked[0].Acknowledged || !acked[1].Acknowledged {
		t.Fatalf("acknowledged %+v", acked)
	}
	expectOpen(t, rt, missing.ID, false)
	expectOpen(t, rt, shortened.ID, false)
	if _, err := rt.AcknowledgeIncident(t.Context(), []string{missing.ID}, "again"); !errors.Is(err, errAcknowledge) {
		t.Fatalf("a second acknowledgement: %v, want it refused", err)
	}
}

// expectOpen checks whether incident id is among rt's pool's open
// incidents, which make FenceIntegrityHealthy False.
func expectOpen(t testing.TB, rt *Runtime, id string, open bool) {
	t.Helper()
	fi, err := rt.FenceIntegrity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	found := slices.ContainsFunc(fi.Open, func(i FenceIncident) bool { return i.ID == id })
	if found != open || (open && (fi.Healthy || fi.Reason != ReasonFenceIncident)) {
		t.Fatalf("FenceIntegrity %+v: incident %s open %v, want %v", fi, id, found, open)
	}
}

// TestRestartReestablishesObligations: a provider down while an entry was
// removed reports it at startup, and reinstalls it; an obligation a crash
// recorded but never added (not installed) is added, with no incident.
// The startup audit hands the pool's FenceIntegrityHealthy, False, to
// Config.FenceIntegrity.
func TestRestartReestablishesObligations(t *testing.T) {
	cfg := testConfig(t)
	rt := newRuntimeWith(t, cfg)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	releaseLater(t, rt, id)
	const removed, crashed = "192.0.2.71", "192.0.2.72"
	fence(t, rt, id, "HostLost", removed)
	// A Fence that crashed between its record and its add.
	err := rt.store.withObligations(t.Context(), func(tx *obligationTx) error {
		tx.o.Seq++
		ref := &fenceRef{ID: newRecordID("", tx.o.Seq), Seq: tx.o.Seq, Pool: cfg.Pool, Volume: id, Holder: "host/" + crashed, Reason: "HostLost", UpTo: 1, Since: time.Now()}
		tx.o.Entries["range "+crashed+"/32"] = &fenceEntry{Range: true, Addr: crashed + "/32", Refs: map[string]*fenceRef{ref.ID: ref}}
		return tx.save()
	})
	if err != nil {
		t.Fatal(err)
	}
	rt.Close()
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": removed + "/32"})

	incidents := make(chan FenceIncident, 16)
	integrity := make(chan FenceIntegrity, 16)
	cfg.FenceAuditInterval = time.Hour
	cfg.FenceIncident = func(i FenceIncident) { incidents <- i }
	cfg.FenceIntegrity = func(fi FenceIntegrity) { integrity <- fi }
	deleteLater(t, newRuntimeWith(t, cfg), id)
	var got FenceIncident
	select {
	case got = <-incidents:
		if got.Entry != "range "+removed+"/32" || got.Kind != IncidentMissing || !got.Reinstalled {
			t.Fatalf("the startup audit's incident %+v, want %s missing, reinstalled", got, removed)
		}
	case <-time.After(time.Minute):
		t.Fatal("the restarted provider reported no incident for the entry removed while it was down")
	}
	select {
	case fi := <-integrity:
		if fi.Healthy || !slices.ContainsFunc(fi.Open, func(i FenceIncident) bool { return i.ID == got.ID }) {
			t.Fatalf("FenceIntegrity after the startup audit %+v, want False with %s open", fi, got.ID)
		}
	case <-time.After(time.Minute):
		t.Fatal("the startup audit handed no FenceIntegrity")
	}
	listed := listedUntil(t)
	for _, ip := range []string{removed, crashed} {
		if until := listed[ip+":0/32"]; until.Unix() != cephLatest.Unix() {
			t.Errorf("%s is listed until %v after the restart, want %v", ip, until, cephLatest)
		}
	}
	select {
	case i := <-incidents:
		t.Fatalf("a second incident: %s", i.Message())
	case <-time.After(time.Second):
	}
	ackLater(t, rt, got.ID)
}

// ackLater acknowledges incident id when the test ends: the record is the
// test cluster's, shared by the tests.
func ackLater(t testing.TB, _ *Runtime, id string) {
	t.Helper()
	cfg := testConfig(t)
	t.Cleanup(func() {
		a, err := NewAdmin(cfg)
		if err != nil {
			t.Error(err)
			return
		}
		defer a.Close()
		if _, err := a.AcknowledgeIncident(context.Background(), []string{id}, "test cleanup"); err != nil {
			t.Errorf("acknowledging %s: %v", id, err)
		}
	})
}

// TestFenceNeverRemovesAnOwedShorterEntry (F2): an entry listed to lapse
// already (a lock breaker's, an operator's, or the provider's before the
// fix) is never removed to be added until 2106: that would unfence its
// client for an OSD map epoch. The Fence fails, non-transient, while it
// is shorter: no replacement writer is let in on it. Once it lapsed, it
// is added until 2106, and the Fence succeeds.
func TestFenceNeverRemovesAnOwedShorterEntry(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.73"
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "add", "addr": host + "/32", "expire": json.Number("8.0")})
	short := listedUntil(t)[host+":0/32"]
	req := &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{host}}
	_, err := rt.Fence(t.Context(), req)
	expectReason(t, err, eristatus.ReasonUnsupported, "a Fence whose entry is listed to lapse")
	if until, ok := listedUntil(t)[host+":0/32"]; !ok || !until.Equal(short) {
		t.Fatalf("the shorter range after the Fence: until %v (%v), want it left until %v", until, ok, short)
	}
	if o := obligationOf(t, rt, id, "host/"+host); o.Installed {
		t.Fatalf("obligation %+v installed on a shorter entry", o)
	}
	done := false
	for range 60 {
		if _, err := rt.AuditFences(t.Context()); err != nil && !errors.Is(err, errNotEstablished) {
			t.Fatal(err)
		}
		if _, err = rt.Fence(t.Context(), req); err == nil {
			done = true
			break
		}
		time.Sleep(2 * time.Second)
	}
	if !done {
		t.Fatalf("the Fence still fails after the shorter entry lapsed: %v", err)
	}
	if until := listedUntil(t)[host+":0/32"]; until.Unix() != cephLatest.Unix() {
		t.Fatalf("the range is listed until %v, want %v", until, cephLatest)
	}
}

// TestFenceFailsWhenTheEntryWouldExpire: a Fence whose entry the cluster
// keeps for a while only (here: added for an hour) fails, non-transient
// (UNSUPPORTED): core then reports it Failed, and does not recover the
// epoch on an exclusion that lapses.
func TestFenceFailsWhenTheEntryWouldExpire(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	rt.cluster.fenceExpire = time.Hour
	_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{"192.0.2.74"}})
	expectReason(t, err, eristatus.ReasonUnsupported, "a Fence whose entry expires")
}

// TestUnpublishOfAConnectedClientIsAnObligation: an Unpublish whose user
// still has a session (a client not unmapped) fences it until 2106; one
// without leaves no obligation.
func TestUnpublishOfAConnectedClientIsAnObligation(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	att, key := publishKey(t, rt, id, 1)
	addr := openClient(t, rt, att, key, id)
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}
	if obs := obligationsOf(t, rt, id); len(obs) != 1 || obs[0].Holder != attachmentHolder(att) || obs[0].Reason != "Unpublish" {
		t.Fatalf("obligations %+v, want the connected attachment's", obs)
	}
	if until := listedUntil(t)[bareAddr(addr)]; until.Unix() != cephLatest.Unix() {
		t.Fatalf("%s is listed until %v, want %v", addr, until, cephLatest)
	}
	other, _ := publishKey(t, rt, id, 2)
	if err := unpublish(rt, other, id); err != nil {
		t.Fatal(err)
	}
	if obs := obligationsOf(t, rt, id); len(obs) != 1 {
		t.Fatalf("an Unpublish without a session left an obligation: %+v", obs)
	}
}

// TestManualFenceSparesTheHostsOtherVolumes: a Manual Fence cuts off the
// fenced holder's client only: another volume's client on the same host
// (here: this process) still writes.
func TestManualFenceSparesTheHostsOtherVolumes(t *testing.T) {
	rt := newRuntime(t)
	a, b := newReadyVolume(t, rt), newReadyVolume(t, rt)
	releaseLater(t, rt, a)
	attA, keyA := publishKey(t, rt, a, 1)
	attB, keyB := publishKey(t, rt, b, 1)
	imgA, err := openAs(t, attA, keyA, a)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = imgA.Close() })
	imgB, err := openAs(t, attB, keyB, b)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = imgB.Close() })
	data := bytes.Repeat([]byte{7}, 4096)
	for _, img := range []*rbd.Image{imgA, imgB} {
		if _, err := img.WriteAt(data, 0); err != nil {
			t.Fatal(err)
		}
	}
	fence(t, rt, a, "Manual")
	if _, err := imgA.WriteAt(data, 4096); err == nil {
		t.Fatal("the fenced holder still writes")
	}
	if _, err := imgB.WriteAt(data, 4096); err != nil {
		t.Fatalf("the other volume's client on the same host: %v", err)
	}
}

// TestFenceRecordIsTheClusters (F1): the OSD blocklist is the cluster's,
// and so is the fence record. A provider of a second pool on the same
// cluster refuses to start with a record of its own (its pool as the
// home), and starts with the cluster's (--fence-record-pool). Then the two
// pools' Fences of one lost host are two obligations on one range, in one
// record: releasing the first pool's keeps the range for the second's,
// and every provider sees, and audits, both.
func TestFenceRecordIsTheClusters(t *testing.T) {
	c := cephtest.Shared(t)
	second := "ectobase-f1-" + randHex(3)
	monCmd(t, map[string]any{"prefix": "osd pool create", "pool": second, "pg_num": 8})
	monCmd(t, map[string]any{"prefix": "osd pool set", "pool": second, "var": "size", "val": "1", "yes_i_really_mean_it": true})
	monCmd(t, map[string]any{"prefix": "osd pool application enable", "pool": second, "app": "rbd"})

	first := newRuntime(t)
	cfg := testConfig(t)
	cfg.Pool = second
	if _, err := New(cfg); !errors.Is(err, errFenceHome) || !strings.Contains(err.Error(), "--fence-record-pool="+c.Pool) {
		t.Fatalf("a provider of pool %s with a fence record of its own: %v, want it refused, naming %s", second, err, c.Pool)
	}
	cfg.FenceRecordPool = c.Pool
	other := newRuntimeWith(t, cfg)
	home, err := other.cluster.claimed()
	if err != nil {
		t.Fatal(err)
	}
	if mine, _ := first.cluster.fenceHome(); home != mine {
		t.Fatalf("the claim %+v, want the first provider's home %+v", home, mine)
	}

	a, b := newReadyVolume(t, first), newReadyVolume(t, other)
	releaseLater(t, first, a)
	releaseLater(t, other, b)
	const host = "192.0.2.78"
	fence(t, first, a, "HostLost", host)
	fence(t, other, b, "HostLost", host)
	oa, ob := obligationOf(t, other, a, "host/"+host), obligationOf(t, first, b, "host/"+host)
	if oa.Pool != c.Pool || ob.Pool != second || !slices.Equal(oa.SharedWith, []string{ob.ID}) {
		t.Fatalf("obligations %+v and %+v, want one per pool sharing the range", oa, ob)
	}
	_, seq, err := first.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.ReleaseFence(t.Context(), FenceRelease{Obligations: []string{oa.ID}, AsOf: seq, Evidence: EvidenceRebooted, Note: "rebooted, by the test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.AuditFences(t.Context()); err != nil {
		t.Fatal(err)
	}
	if until, ok := listedUntil(t)[host+":0/32"]; !ok || until.Unix() != cephLatest.Unix() {
		t.Fatalf("the range after the first pool's release and its audit: until %v (%v), want it kept for pool %s", until, ok, second)
	}
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
	got := auditFor(t, first, "range "+host+"/32")
	if got.Kind != IncidentMissing || !got.Reinstalled || !slices.Equal(got.Pools, []string{second}) {
		t.Fatalf("the first pool's audit of the second's entry: %+v, want it missing, reinstalled, of pool %s", got, second)
	}
	ackLater(t, first, got.ID)
	fi, err := other.FenceIntegrity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if fi.Healthy || !slices.ContainsFunc(fi.Open, func(i FenceIncident) bool { return i.ID == got.ID }) {
		t.Fatalf("pool %s's FenceIntegrity %+v, want the incident the other provider found open", second, fi)
	}
}

// TestFenceRecordClaimIsACompareAndSwap: the claim is the monitors':
// an identical claim is accepted, another one refused, whoever makes it.
func TestFenceRecordClaimIsACompareAndSwap(t *testing.T) {
	rt := newRuntime(t)
	h, err := rt.cluster.fenceHome()
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.cluster.ensureClaim(h); err != nil {
		t.Fatalf("the same claim again: %v", err)
	}
	moved := h
	moved.poolID += 1000
	if err := rt.cluster.ensureClaim(moved); !errors.Is(err, errFenceHome) {
		t.Fatalf("another claim: %v, want it refused", err)
	}
	if got, err := rt.cluster.claimed(); err != nil || got != h {
		t.Fatalf("the claim after a refused one: %+v, %v; want %+v", got, err, h)
	}
}

// openClient opens volume id's image as attachment att, so its client has
// a session and a watch, and returns the address Fence blocklists.
func openClient(t testing.TB, rt *Runtime, att, key, id string) string {
	t.Helper()
	img, err := openAs(t, att, key, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ws, err := rt.cluster.watchers(ioctx.IOContext)
	if err != nil || len(ws) != 1 {
		t.Fatalf("watchers = %v, %v; want the client's one", ws, err)
	}
	return bareAddr(ws[0].Addr)
}

func fence(t testing.TB, rt *Runtime, id, reason string, hosts ...string) {
	t.Helper()
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: reason, HostAddresses: hosts}); err != nil {
		t.Fatal(err)
	}
}

func obligationsOf(t testing.TB, rt *Runtime, id string) []FenceObligation {
	t.Helper()
	all, _, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var out []FenceObligation
	for _, o := range all {
		if o.Volume == id {
			out = append(out, o)
		}
	}
	return out
}

// obligationOf returns volume id's only obligation of holder.
func obligationOf(t testing.TB, rt *Runtime, id, holder string) FenceObligation {
	t.Helper()
	var out []FenceObligation
	for _, o := range obligationsOf(t, rt, id) {
		if o.Holder == holder {
			out = append(out, o)
		}
	}
	if len(out) != 1 {
		t.Fatalf("volume %s's obligations of %s: %+v, want one", id, holder, out)
	}
	return out[0]
}

func mustKey(t testing.TB, isRange bool, addr string) string {
	t.Helper()
	k, err := entryKey(isRange, addr)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// auditFor audits rt's fences and returns the incident of entry key, if
// any.
func auditFor(t testing.TB, rt *Runtime, key string) FenceIncident {
	t.Helper()
	incidents, err := rt.AuditFences(t.Context())
	if err != nil && !errors.Is(err, errNotEstablished) {
		t.Fatal(err)
	}
	for _, i := range incidents {
		if i.Entry == key {
			return i
		}
	}
	return FenceIncident{}
}

func monCmd(t testing.TB, cmd map[string]any) {
	t.Helper()
	b, _ := json.Marshal(cmd)
	if _, info, err := cephtest.Shared(t).Admin(t).MonCommand(b); err != nil {
		t.Fatalf("%v: %v (%s)", cmd, err, info)
	}
}

func countFunc[T any](s []T, f func(T) bool) int {
	n := 0
	for _, v := range s {
		if f(v) {
			n++
		}
	}
	return n
}

func TestEntryKey(t *testing.T) {
	for _, c := range []struct {
		isRange bool
		in      string
		want    string
	}{
		{false, "10.0.0.1:6801/1234", "addr 10.0.0.1:6801/1234"},
		{false, "v2:10.0.0.1:6801/1234", "addr 10.0.0.1:6801/1234"},
		{false, "any:10.0.0.1:0/0", "addr 10.0.0.1:0/0"},
		{false, "[2001:db8::1]:6801/7", "addr [2001:db8::1]:6801/7"},
		{false, "[::ffff:10.0.0.2]:1/2", "addr 10.0.0.2:1/2"},
		{true, "192.0.2.1/32", "range 192.0.2.1/32"},
		{true, "192.0.2.1:0/32", "range 192.0.2.1/32"},
		{true, "2001:db8::10/128", "range 2001:db8::10/128"},
		{true, "[2001:db8::10]:0/128", "range 2001:db8::10/128"},
	} {
		if got, err := entryKey(c.isRange, c.in); err != nil || got != c.want {
			t.Errorf("entryKey(%v, %q) = %q, %v; want %q", c.isRange, c.in, got, err, c.want)
		}
	}
	for _, bad := range []string{"10.0.0.1", "10.0.0.1:1", "nonsense/1"} {
		if _, err := entryKey(false, bad); err == nil {
			t.Errorf("entryKey(false, %q) parsed", bad)
		}
	}
}

func TestParseBlocklist(t *testing.T) {
	out := `[{"addr":"10.0.0.1:0/1234","until":"2106-02-07T06:28:15.000000+0000"},{"addr":"10.0.0.2:0/5","until":"2026-12-19T22:00:00.000000+0100"}]` +
		`[{"range":"192.0.2.1:0/32","until":"2106-02-07T06:28:15.000000+0000"}]`
	got, err := parseBlocklist([]byte(out))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]time.Time{
		"addr 10.0.0.1:0/1234": cephLatest,
		"addr 10.0.0.2:0/5":    time.Date(2026, 12, 19, 21, 0, 0, 0, time.UTC),
		"range 192.0.2.1/32":   cephLatest,
	}
	if len(got) != len(want) {
		t.Fatalf("parsed %v, want %v", got, want)
	}
	for k, w := range want {
		if !got[k].Equal(w) {
			t.Errorf("%s until %v, want %v", k, got[k], w)
		}
	}
}

// TestUntilCephLatest: only the latest expiry Ceph represents is the
// fence an obligation needs; any earlier one, even decades ahead, was
// added by someone else and lapses.
func TestUntilCephLatest(t *testing.T) {
	now := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		until time.Time
		want  bool
	}{
		{cephLatest, true},
		{cephLatest.Add(999 * time.Millisecond), true},
		{cephLatest.Add(-time.Second), false},
		{now.Add(2*time.Hour + 45*time.Minute), false},
		{now.Add(50 * 365 * 24 * time.Hour), false},
	} {
		if got := untilCephLatest(c.until); got != c.want {
			t.Errorf("untilCephLatest(%v) = %v, want %v", c.until, got, c.want)
		}
	}
	if fenceExpire.Seconds() < math.MaxUint32 {
		t.Errorf("fenceExpire %v is less than uint32 seconds: the monitor would not saturate it", fenceExpire)
	}
}

// TestCephBlocklistMechanism pins what the fence obligations rest on, on
// the test cluster's Ceph (20.2.4): an expiry of 0 is now, not never; a
// second add keeps an entry's first expiry; any expiry past the largest
// time Ceph represents saturates there, for an address and a range.
func TestCephBlocklistMechanism(t *testing.T) {
	c, _ := testStore(t)
	const addr, rng = "198.51.100.90:0/4242", "198.51.100.91/32"
	t.Cleanup(func() {
		_ = c.removeEntry(false, addr)
		_ = c.removeEntry(true, rng)
	})
	until := func(isRange bool, s string) time.Time {
		t.Helper()
		all, err := c.blocklistEntries()
		if err != nil {
			t.Fatal(err)
		}
		u, ok := all[mustKey(t, isRange, s)]
		if !ok {
			t.Fatalf("%s is not listed", s)
		}
		return u
	}
	near := func(got, want time.Time, what string) {
		t.Helper()
		if d := got.Sub(want); d < -time.Minute || d > time.Minute {
			t.Fatalf("%s: listed until %v, want about %v", what, got, want)
		}
	}

	if err := c.addEntry(false, addr, 0); err != nil {
		t.Fatal(err)
	}
	near(until(false, addr), time.Now(), "an expiry of 0")
	if err := c.removeEntry(false, addr); err != nil {
		t.Fatal(err)
	}

	if err := c.addEntry(false, addr, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	first := until(false, addr)
	near(first, time.Now().Add(10*time.Minute), "an expiry of 10 min")
	if err := c.addEntry(false, addr, fenceExpire); err != nil {
		t.Fatal(err)
	}
	if again := until(false, addr); !again.Equal(first) {
		t.Fatalf("a second add moved the expiry from %v to %v", first, again)
	}
	if err := c.removeEntry(false, addr); err != nil {
		t.Fatal(err)
	}

	for _, expire := range []time.Duration{fenceExpire, 1 << 62} {
		for _, e := range []struct {
			isRange bool
			s       string
		}{{false, addr}, {true, rng}} {
			if err := c.addEntry(e.isRange, e.s, expire); err != nil {
				t.Fatal(err)
			}
			if u := until(e.isRange, e.s); u.Unix() != math.MaxUint32 {
				t.Fatalf("%s added for %v: listed until %v, want %v", e.s, expire, u, cephLatest)
			}
			if err := c.removeEntry(e.isRange, e.s); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestFenceFailsWhenItCannotRecord: a Fence that cannot record its
// obligation (here: the record's lock held elsewhere past the lock
// timeout) fails, non-transient (UNSUPPORTED), and adds no entry.
func TestFenceFailsWhenItCannotRecord(t *testing.T) {
	cfg := testConfig(t)
	cfg.LockTimeout = 2 * time.Second
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	h, err := rt.cluster.fenceHome()
	if err != nil {
		t.Fatal(err)
	}
	sys, err := rt.cluster.homeIOCtx(h)
	if err != nil {
		t.Fatal(err)
	}
	defer sys.Destroy()
	const cookie = "test-holds-the-obligations"
	if ret, err := sys.LockExclusive(h.oid, lockName, cookie, lockDesc, time.Minute, nil); err != nil || ret != 0 {
		t.Fatalf("taking the obligations' lock: %d, %v", ret, err)
	}
	defer func() { _, _ = sys.Unlock(h.oid, lockName, cookie) }()
	const host = "192.0.2.75"
	_, err = rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{host}})
	expectReason(t, err, eristatus.ReasonUnsupported, "a Fence that cannot record its obligation")
	if _, ok := listedUntil(t)[host+":0/32"]; ok {
		t.Fatal("a Fence that recorded no obligation blocklisted the range")
	}
}

// TestReleaseRacingAFence: a release and a Fence of the same entry, run
// concurrently, never leave the entry listed without an obligation (a
// leak no release would ever remove), nor an obligation without its
// entry: the record and the entry change together, under the
// obligations' lock.
func TestReleaseRacingAFence(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.76"
	key := "range " + host + "/32"
	for round := range 6 {
		obs, seq, err := rt.FenceObligations(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, o := range obs {
			if o.Volume == id {
				ids = append(ids, o.ID)
			}
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: int64(round + 1), Reason: "HostLost", HostAddresses: []string{host}}); err != nil {
				t.Errorf("round %d: Fence: %v", round, err)
			}
		})
		wg.Go(func() {
			_, err := rt.ReleaseFence(t.Context(), FenceRelease{Obligations: ids, AsOf: max(seq, 1), Evidence: EvidencePhysicallyFenced, Note: "race test"})
			if err != nil && !errors.Is(err, errRelease) {
				t.Errorf("round %d: release: %v", round, err)
			}
		})
		wg.Wait()
		_, listed := listedUntil(t)[host+":0/32"]
		owed := false
		for _, o := range obligationsOf(t, rt, id) {
			owed = owed || o.Entry == key
		}
		if listed != owed {
			t.Fatalf("round %d: the range is listed %v, owed %v", round, listed, owed)
		}
	}
}
