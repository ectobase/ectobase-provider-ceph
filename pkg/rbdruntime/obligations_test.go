// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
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

// TestFenceEntriesNeverExpire: every entry a Fence adds, a fenced
// holder's sessions and watch and a lost host's range, is listed with
// the latest expiry Ceph can represent: a krbd client has no blocklist
// latch and writes again once its entry is gone.
func TestFenceEntriesNeverExpire(t *testing.T) {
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
			t.Errorf("%s is blocklisted until %v, want %v (never to expire)", entry, until.UTC(), cephLatest.UTC())
		}
	}
}

// TestFenceEntriesAreObligations: the entries of TestFenceEntriesNeverExpire
// are recorded as obligations: the holder's on its client's address, the
// lost host's on its range.
func TestFenceEntriesAreObligations(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	att, key := publishKey(t, rt, id, 1)
	addr := openClient(t, rt, att, key, id)
	releaseLater(t, rt, id)
	fence(t, rt, id, "HostLost", "192.0.2.67")
	obs := obligationsOf(t, rt, id)
	want := map[string][]string{
		id + "/" + attachmentHolder(att): {mustKey(t, false, addr)},
		id + "/host/192.0.2.67":          {"range 192.0.2.67/32"},
	}
	if len(obs) != len(want) {
		t.Fatalf("obligations %+v, want %v", obs, want)
	}
	for _, o := range obs {
		if !slices.Equal(o.Entries, want[o.ID]) || !o.Installed || o.Reason != "HostLost" {
			t.Errorf("obligation %+v, want entries %v, installed, reason HostLost", o, want[o.ID])
		}
	}
}

// TestFenceObligationsOutliveEverythingButARelease: Unfence, Unpublish,
// DeleteVolume and a restart of the provider release nothing; the
// entries stay listed for good.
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

// TestReleaseOnEvidenceOnly: a release needs a known evidence, a note,
// an evidence that fits the obligation, and, for an attachment's, its
// user gone; then it removes the entry.
func TestReleaseOnEvidenceOnly(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	att, key := publishKey(t, rt, id, 1)
	addr := openClient(t, rt, att, key, id)
	releaseLater(t, rt, id)
	fence(t, rt, id, "HostLost", "192.0.2.68")
	holder := attachmentHolder(att)
	refuse := func(rel FenceRelease, what string) {
		t.Helper()
		rel.Volume = id
		if _, err := rt.ReleaseFence(t.Context(), rel); !errors.Is(err, errRelease) {
			t.Fatalf("a release %s: %v, want it refused", what, err)
		}
	}
	for _, ev := range []Evidence{"", "user-deleted", "host-deleted", "lease-expired", "expired", "host-ready"} {
		refuse(FenceRelease{Holders: []string{holder}, Evidence: ev, Note: "n"}, "on "+string(ev))
	}
	refuse(FenceRelease{Holders: []string{holder}, Evidence: EvidenceUnmapped}, "without a note")
	refuse(FenceRelease{Holders: []string{"host/192.0.2.68"}, Evidence: EvidenceUnmapped, Note: "n"}, "of a host on an unmap")
	refuse(FenceRelease{Holders: []string{"attachment/nobody"}, Evidence: EvidenceUnmapped, Note: "n"}, "of no obligation")
	// Its credentials exist again: not revoked.
	c.NewUser(t, rbdconn.User(att), id)
	refuse(FenceRelease{Holders: []string{holder}, Evidence: EvidenceUnmapped, Note: "n"}, "while the attachment's user exists")
	refuse(FenceRelease{Holders: []string{holder}, Evidence: EvidenceRebooted, Note: "n"}, "on a reboot while the attachment's user exists")
	if err := c.RemoveUser(rbdconn.User(att)); err != nil {
		t.Fatal(err)
	}
	if _, ok := listedUntil(t)[bareAddr(addr)]; !ok {
		t.Fatal("a refused release removed the entry")
	}
	got, err := rt.ReleaseFence(t.Context(), FenceRelease{Volume: id, Holders: []string{holder}, Evidence: EvidenceUnmapped, Note: "unmapped on host A, verified by the test"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{id + "/" + holder}; !slices.Equal(got.Obligations, want) || !slices.Equal(got.Removed, []string{mustKey(t, false, addr)}) {
		t.Fatalf("released %+v, want %v and its entry", got, want)
	}
	if _, ok := listedUntil(t)[bareAddr(addr)]; ok {
		t.Fatal("the released entry is still listed")
	}
	if _, ok := listedUntil(t)["192.0.2.68:0/32"]; !ok {
		t.Fatal("the release of the attachment's obligation removed the host's range")
	}
}

// TestSharedRangeIsReferenceCounted: two volumes of one lost host share
// its range; releasing one volume's obligation keeps it for the other.
func TestSharedRangeIsReferenceCounted(t *testing.T) {
	rt := newRuntime(t)
	a, b := newReadyVolume(t, rt), newReadyVolume(t, rt)
	releaseLater(t, rt, a)
	releaseLater(t, rt, b)
	const host, rng = "192.0.2.69", "range 192.0.2.69/32"
	fence(t, rt, a, "HostLost", host)
	fence(t, rt, b, "HostLost", host)
	fence(t, rt, a, "HostLost", host)
	for _, id := range []string{a, b} {
		if obs := obligationsOf(t, rt, id); len(obs) != 1 || !slices.Equal(obs[0].Shared, []string{rng}) {
			t.Fatalf("volume %s's obligations %+v, want one sharing %s", id, obs, rng)
		}
	}
	rel := FenceRelease{Volume: a, Evidence: EvidenceRebooted, Note: "host rebooted, verified by the test"}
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
	rel.Volume = b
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

// TestAuditReportsARemovedOrShortenedEntry: an entry removed out of band,
// or replaced by one that expires, while its obligation stands, is a
// data-integrity incident: reported (log, Config.FenceIncident, the
// record), and reinstalled, which cannot prove that no fenced client
// wrote meanwhile.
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
	got := auditFor(t, rt, key)
	if got.Kind != IncidentMissing || !got.Reinstalled || !slices.Equal(got.Volumes, []string{id}) ||
		!strings.Contains(got.Message(), "cannot prove") {
		t.Fatalf("incident %+v (%s), want a missing entry, reinstalled", got, got.Message())
	}
	if until := listedUntil(t)[host+":0/32"]; until.Unix() != cephLatest.Unix() {
		t.Fatalf("the reinstalled range is listed until %v, want %v", until, cephLatest)
	}

	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "add", "addr": host + "/32", "expire": json.Number("3600.0")})
	if got = auditFor(t, rt, key); got.Kind != IncidentShortened || !got.Reinstalled || got.Until == nil {
		t.Fatalf("incident %+v, want a shortened entry, reinstalled", got)
	}
	if until := listedUntil(t)[host+":0/32"]; until.Unix() != cephLatest.Unix() {
		t.Fatalf("the reinstalled range is listed until %v, want %v", until, cephLatest)
	}
	if n := countFunc(incidents, func(i FenceIncident) bool { return i.Entry == key }); n != 2 {
		t.Fatalf("Config.FenceIncident got %d incidents of %s, want 2", n, key)
	}
	if obs := obligationsOf(t, rt, id); len(obs) != 1 || obs[0].Incidents != 2 {
		t.Fatalf("the record's obligations %+v, want 2 incidents on it", obs)
	}
	if got := auditFor(t, rt, key); got.Entry != "" {
		t.Fatalf("an incident on an entry in place: %+v", got)
	}
}

// TestRestartReestablishesObligations: a provider down while an entry was
// removed reports it at startup, and reinstalls it; an obligation a crash
// recorded but never added (not installed) is added, with no incident.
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
		tx.o.Entries["range "+crashed+"/32"] = &fenceEntry{Range: true, Addr: crashed + "/32", Refs: map[string]*fenceRef{
			id + "/host/" + crashed: {Volume: id, Holder: "host/" + crashed, Reason: "HostLost", Since: time.Now()},
		}}
		return tx.save()
	})
	if err != nil {
		t.Fatal(err)
	}
	rt.Close()
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": removed + "/32"})

	incidents := make(chan FenceIncident, 16)
	cfg.FenceAuditInterval = time.Hour
	cfg.FenceIncident = func(i FenceIncident) { incidents <- i }
	deleteLater(t, newRuntimeWith(t, cfg), id)
	select {
	case i := <-incidents:
		if i.Entry != "range "+removed+"/32" || i.Kind != IncidentMissing || !i.Reinstalled {
			t.Fatalf("the startup audit's incident %+v, want %s missing, reinstalled", i, removed)
		}
	case <-time.After(time.Minute):
		t.Fatal("the restarted provider reported no incident for the entry removed while it was down")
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
}

// TestFenceReplacesAnExpiringEntry: an entry listed to expire already (a
// lock breaker's, or an earlier provider's) is replaced by one that never
// does: Ceph keeps a listed entry's expiry on a second add.
func TestFenceReplacesAnExpiringEntry(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.73"
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "add", "addr": host + "/32", "expire": json.Number("600.0")})
	fence(t, rt, id, "HostLost", host)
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
// still has a session (a client not unmapped) fences it for good; one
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
	all, err := rt.FenceObligations(t.Context())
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
	if err != nil {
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

func TestNeverExpires(t *testing.T) {
	now := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		until time.Time
		want  bool
	}{
		{cephLatest, true},
		{now.Add(2*time.Hour + 45*time.Minute), false},
		{now.Add(10 * 365 * 24 * time.Hour), false},
		{now.Add(permanentHorizon), true},
	} {
		if got := neverExpires(c.until, now); got != c.want {
			t.Errorf("neverExpires(%v) = %v, want %v", c.until, got, c.want)
		}
	}
	// In 2090, the saturated maximum is less than the horizon away, and
	// still never expires.
	if !neverExpires(cephLatest, time.Date(2090, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Error("cephLatest expires in 2090")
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
	sys, err := rt.cluster.ioctx(systemNamespace)
	if err != nil {
		t.Fatal(err)
	}
	defer sys.Destroy()
	const cookie = "test-holds-the-obligations"
	if ret, err := sys.LockExclusive(obligationsOID, lockName, cookie, lockDesc, time.Minute, nil); err != nil || ret != 0 {
		t.Fatalf("taking the obligations' lock: %d, %v", ret, err)
	}
	defer func() { _, _ = sys.Unlock(obligationsOID, lockName, cookie) }()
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
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: int64(round + 1), Reason: "HostLost", HostAddresses: []string{host}}); err != nil {
				t.Errorf("round %d: Fence: %v", round, err)
			}
		})
		wg.Go(func() {
			_, err := rt.ReleaseFence(t.Context(), FenceRelease{Volume: id, Evidence: EvidencePhysicallyFenced, Note: "race test"})
			if err != nil && !errors.Is(err, errRelease) {
				t.Errorf("round %d: release: %v", round, err)
			}
		})
		wg.Wait()
		_, listed := listedUntil(t)[host+":0/32"]
		owed := false
		for _, o := range obligationsOf(t, rt, id) {
			owed = owed || slices.Contains(o.Entries, key)
		}
		if listed != owed {
			t.Fatalf("round %d: the range is listed %v, owed %v", round, listed, owed)
		}
	}
}
