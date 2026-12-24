// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// impatient is a runtime that waits a second for a lock.
func impatient(t *testing.T) *Runtime {
	t.Helper()
	cfg := testConfig(t)
	cfg.LockTimeout = time.Second
	return newRuntimeWith(t, cfg)
}

func hostFence(id string, upTo int64, hosts ...string) *volumeruntimev1alpha1.FenceRequest {
	return &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: "HostLost", HostAddresses: hosts}
}

// recorded returns the entry key as the record has it, nil when it does not. The
// fault points call it on goroutines that must not end: it never does Fatal.
func recorded(t testing.TB, rt *Runtime, key string) *fenceEntry {
	t.Helper()
	o, err := rt.readFenceRecord()
	if err != nil {
		t.Error(err)
		return nil
	}
	return o.Entries[key]
}

// blocklistRm removes host's range from the OSD blocklist out of band.
func blocklistRm(t testing.TB, host string) {
	t.Helper()
	monCmd(t, map[string]any{"prefix": "osd blocklist", "range": "range", "blocklistop": "rm", "addr": host + "/32"})
}

// TestAnIntendedFenceStandsAlready: while a Fence adds its entry to the
// blocklist, the record is free, and says that the fence stands: another
// process grants nothing at the address, a release of another obligation on the
// entry keeps it, and a grant elsewhere is made.
func TestAnIntendedFenceStandsAlready(t *testing.T) {
	rt, other := newRuntime(t), impatient(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.130"
	key := "range " + host + "/32"

	at := func(host string) *volumeruntimev1alpha1.AuthorizeHostRequest {
		vol := newReadyVolume(t, rt)
		pub := publishReq(newAttachmentID(), vol, 1, active)
		if _, err := rt.Publish(t.Context(), pub); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unpublish(rt, pub.GetAttachmentId(), vol) })
		req := bindReq(pub)
		req.Addresses = []string{host}
		return req
	}
	fenced, healthy := at(host), at("192.0.2.131")

	hit := false
	defer faults.Set("rbdruntime.entries.recorded", func() error {
		hit = true
		if e := recorded(t, other, key); e == nil || len(e.Refs) != 1 || e.Installed {
			t.Errorf("the entry in the record %+v, want it intended", e)
		}
		if _, ok := listedUntil(t)[host+":0/32"]; ok {
			t.Error("the entry is listed already: the test shows nothing")
		}
		_, err := other.AuthorizeHost(t.Context(), fenced)
		if got := eristatus.Reason(err); got != eristatus.ReasonHostNotAuthorized {
			t.Errorf("AuthorizeHost at the address being fenced: %v, want %s", err, eristatus.ReasonHostNotAuthorized)
		}
		if users := usersOf(t, fenced.GetAttachmentId()); len(users) != 0 {
			t.Errorf("the refused AuthorizeHost made %v", users)
		}
		if _, err := other.AuthorizeHost(t.Context(), healthy); err != nil {
			t.Errorf("AuthorizeHost at another address meanwhile: %v", err)
		}
		// Needs the record's lock.
		if _, _, err := other.FenceObligations(t.Context()); err != nil {
			t.Errorf("the record's lock is held while the monitors commit: %v", err)
		}
		return nil
	})()
	fence(t, rt, id, "HostLost", host)
	if !hit {
		t.Fatal("the Fence did not pass between its record and its entry")
	}
	if o := obligationOf(t, rt, id, "host/"+host); !o.Installed || o.Until == nil {
		t.Fatalf("the obligation after the Fence %+v, want it installed", o)
	}
}

// TestAFenceRecordedDuringAGrantRefusesIt: a host-wide fence recorded after an
// AuthorizeHost verified the record, and before it answers, refuses it, and the
// user it made goes. So nobody gets a key for the address.
func TestAFenceRecordedDuringAGrantRefusesIt(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	id, lost := newReadyVolume(t, rt), newReadyVolume(t, rt)
	releaseLater(t, rt, lost)
	const host = "192.0.2.132"
	pub := publishReq(newAttachmentID(), id, 1, active)
	if _, err := rt.Publish(t.Context(), pub); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unpublish(rt, pub.GetAttachmentId(), id) })
	req := bindReq(pub)
	req.Addresses = []string{host}
	rt.granting = func() {
		if _, err := other.Fence(t.Context(), hostFence(lost, 1, host)); err != nil {
			t.Errorf("the Fence during the grant: %v", err)
		}
	}
	resp, err := rt.AuthorizeHost(t.Context(), req)
	rt.granting = nil
	expectReason(t, err, eristatus.ReasonHostNotAuthorized, "an AuthorizeHost during which its host was fenced")
	if len(resp.GetCredential()) > 0 {
		t.Fatal("refused with a credential")
	}
	if users := usersOf(t, pub.GetAttachmentId()); len(users) != 0 {
		t.Fatalf("the refused AuthorizeHost left %v", users)
	}
}

// TestAFenceIsNotOKBeforeItsEntryIsReadBack: the monitors took the entry, but it
// is not on the blocklist when the Fence looks. The Fence fails.
func TestAFenceIsNotOKBeforeItsEntryIsReadBack(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.133"
	reset := faults.Set("rbdruntime.entries.added", func() error { blocklistRm(t, host); return nil })
	_, err := rt.Fence(t.Context(), hostFence(id, 1, host))
	reset()
	expectReason(t, err, eristatus.ReasonUnsupported, "a Fence whose entry is not listed after the add")
	if o := obligationOf(t, rt, id, "host/"+host); o.Installed {
		t.Fatalf("the obligation %+v is installed, and its entry is not listed", o)
	}
	fence(t, rt, id, "HostLost", host)
	if o := obligationOf(t, rt, id, "host/"+host); !o.Installed || o.Until == nil {
		t.Fatalf("the obligation after the Fence again %+v, want it installed", o)
	}
}

// TestACrashLeavesTheEntryToTheNextAudit: a process that dies at any point of
// adding or removing an entry leaves it in the record, and the audit of another
// one finishes it. No entry is listed without being in the record.
func TestACrashLeavesTheEntryToTheNextAudit(t *testing.T) {
	crash := func() error { return errors.New("crash") }
	for i, c := range []struct {
		point   string
		release bool
	}{
		{"recorded", false}, {"added", false}, {"removing", true}, {"removed", true},
	} {
		t.Run(c.point, func(t *testing.T) {
			rt, other := newRuntime(t), newRuntime(t)
			id := newReadyVolume(t, rt)
			releaseLater(t, rt, id)
			host := fmt.Sprintf("192.0.2.%d", 134+i)
			key := "range " + host + "/32"
			if c.release {
				fence(t, rt, id, "HostLost", host)
			}
			o := FenceObligation{}
			if c.release {
				o = obligationOf(t, rt, id, "host/"+host)
			}
			reset := faults.Set("rbdruntime.entries."+c.point, crash)
			var err error
			if c.release {
				_, err = rt.ReleaseFence(t.Context(), FenceRelease{Obligations: []string{o.ID}, AsOf: o.Seq, Evidence: EvidencePhysicallyFenced, Note: "crash test"})
			} else {
				_, err = rt.Fence(t.Context(), hostFence(id, 1, host))
			}
			reset()
			if err == nil {
				t.Fatal("the call that died answered OK")
			}
			e := recorded(t, other, key)
			if e == nil || e.Installed == !c.release || (len(e.Refs) == 0) != c.release {
				t.Fatalf("the entry in the record after the crash: %+v", e)
			}
			if _, err := other.AuditFences(t.Context()); err != nil {
				t.Fatal(err)
			}
			until, listed := listedUntil(t)[host+":0/32"]
			e = recorded(t, other, key)
			if c.release {
				if listed || e != nil {
					t.Fatalf("after the audit the released entry is listed %v, in the record %+v", listed, e)
				}
				return
			}
			if !untilCephLatest(until) || e == nil || !e.Installed {
				t.Fatalf("after the audit the owed entry is listed until %v, in the record %+v", until, e)
			}
		})
	}
}

// TestARemovalLiftsNoNewerFence: while a release removes an entry from the
// blocklist, nobody can owe it anew: the removal could land after the newer
// fence was verified. A Fence of the address waits, and stands afterwards.
func TestARemovalLiftsNoNewerFence(t *testing.T) {
	rt, other := newRuntime(t), impatient(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.138"
	key := "range " + host + "/32"
	fence(t, rt, id, "HostLost", host)
	o := obligationOf(t, rt, id, "host/"+host)
	hit := false
	reset := faults.Set("rbdruntime.entries.removing", func() error {
		hit = true
		_, err := other.Fence(t.Context(), hostFence(id, 2, host))
		if got := eristatus.Reason(err); got != eristatus.ReasonUnsupported {
			t.Errorf("a Fence while its entry is being removed: %v, want it to wait, and fail with %s", err, eristatus.ReasonUnsupported)
		}
		return nil
	})
	out, err := rt.ReleaseFence(t.Context(), FenceRelease{Obligations: []string{o.ID}, AsOf: o.Seq, Evidence: EvidencePhysicallyFenced, Note: "test"})
	reset()
	if err != nil || len(out.Removed) != 1 || !hit {
		t.Fatalf("the release: %+v, %v (passed the removal %v)", out, err, hit)
	}
	if e := recorded(t, rt, key); e != nil {
		t.Fatalf("the refused Fence left %+v", e)
	}
	if _, err := other.Fence(t.Context(), hostFence(id, 2, host)); err != nil {
		t.Fatalf("the Fence after the removal: %v", err)
	}
	if until := listedUntil(t)[host+":0/32"]; !untilCephLatest(until) {
		t.Fatalf("the newer fence's entry is listed until %v", until)
	}
}

// TestAReleaseDuringAnAddLeavesNoEntry: an obligation released on evidence while
// its entry is being added: the removal waits for the add, so the entry does not
// stay listed with nobody to owe it.
func TestAReleaseDuringAnAddLeavesNoEntry(t *testing.T) {
	rt, other := newRuntime(t), impatient(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	const host = "192.0.2.139"
	key := "range " + host + "/32"
	reset := faults.Set("rbdruntime.entries.recorded", func() error {
		e := recorded(t, other, key)
		if e == nil {
			t.Error("the entry is not in the record")
			return nil
		}
		for _, ref := range e.Refs {
			if _, err := other.ReleaseFence(t.Context(), FenceRelease{Obligations: []string{ref.ID}, AsOf: ref.Seq, Evidence: EvidencePhysicallyFenced, Note: "test"}); err == nil {
				t.Error("the release removed an entry that is still being added")
			}
		}
		return nil
	})
	_, _ = rt.Fence(t.Context(), hostFence(id, 1, host))
	reset()
	if e := recorded(t, rt, key); e == nil || len(e.Refs) != 0 {
		t.Fatalf("the entry in the record %+v, want it released, to be removed", e)
	}
	if _, err := other.AuditFences(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, listed := listedUntil(t)[host+":0/32"]; listed || recorded(t, rt, key) != nil {
		t.Fatalf("the released entry is listed %v, in the record %+v", listed, recorded(t, rt, key))
	}
}

// TestManyFencesShareTheirPasses: the obligations of two processes, many at
// once, are all installed, by far fewer rounds of the monitors than there are.
func TestManyFencesShareTheirPasses(t *testing.T) {
	rts := [2]*Runtime{newRuntime(t), newRuntime(t)}
	id := newReadyVolume(t, rts[0])
	releaseLater(t, rts[0], id)
	const each = 40
	var passes atomic.Int32
	defer faults.Set("rbdruntime.entries.recorded", func() error { passes.Add(1); return nil })()
	both(rts, func(n int, rt *Runtime) {
		var wg sync.WaitGroup
		for i := range each {
			wg.Go(func() {
				b := rt.newFenceBatch(t.Context(), nil, id, "Many", 0)
				if err := errors.Join(b.add("attachment/many", false, fmt.Sprintf("10.7.%d.%d:0/1", n, i+1)), b.establish()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	})
	obs := obligationsOf(t, rts[0], id)
	if n := countFunc(obs, func(o FenceObligation) bool { return o.Installed && o.Until != nil }); n != 2*each {
		t.Fatalf("%d of %d obligations are installed, want %d", n, len(obs), 2*each)
	}
	if n := passes.Load(); n > each/2 {
		t.Fatalf("%d obligations took %d passes", 2*each, n)
	}
}

// TestAFenceAddsItsEntriesAtOnce: the monitors make about one OSD map a second. The
// clients of a Fence, of several holders and with and without a session, and the
// lost host's address go out in one pass.
func TestAFenceAddsItsEntriesAtOnce(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	var clients []string
	for i, mode := range []corev1alpha1.GrantMode{active, target} {
		req := publishReq("att-"+randHex(6), id, int64(i+1), mode)
		bound := holderAt(t, rt, req, testHostAddr)
		user, key, _ := strings.Cut(authorize(t, rt, bound), ":")
		for range 2 { // As a read-only and a read-write mapping.
			conn, err := cephtest.Shared(t).ConnectAs(user, key)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Shutdown()
		}
		cs, err := clientsOf(rt, req.GetAttachmentId(), id)
		if err != nil {
			t.Fatal(err)
		}
		clients = append(clients, cs...)
	}
	if len(clients) != 4 {
		t.Fatalf("clients %v, want 4", clients)
	}
	passes := 0
	defer faults.Set("rbdruntime.entries.recorded", func() error { passes++; return nil })()
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 2, Reason: "HostLost", HostAddresses: []string{"192.0.2.177"}}); err != nil {
		t.Fatal(err)
	}
	l := listedUntil(t)
	for _, addr := range append(clients, "192.0.2.177:0/32") {
		if _, ok := l[addr]; !ok {
			t.Errorf("%s is not blocklisted", addr)
		}
	}
	if passes != 1 {
		t.Fatalf("the entries went out in %d passes, want 1", passes)
	}
}
