// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// How a holder ends and the next one takes over (statement.go), against the test
// cluster, with librbd clients for the hosts. krbd, and the plugin's part, are
// the VM tests' (test/endtoend).

// handoverFixture is a volume with a source attachment at epoch 1, its librbd
// client writing and holding the image's exclusive lock, and a read-write target
// published at epoch 2.
type handoverFixture struct {
	rt             *Runtime
	vol            string
	src, tgt       string
	srcImg         *rbd.Image
	srcKey, tgtKey string
}

func newHandoverFixture(t *testing.T) *handoverFixture {
	t.Helper()
	f := &handoverFixture{rt: newRuntime(t)}
	f.vol, f.src, f.tgt = newReadyVolume(t, f.rt), newAttachmentID(), newAttachmentID()
	pub, err := publish(t, f.rt, publishReq(f.src, f.vol, 1, active))
	if err != nil {
		t.Fatal(err)
	}
	f.srcKey = string(pub.GetConnection().GetCredential())
	if f.srcImg, err = openAs(t, f.srcKey, f.vol); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.srcImg.Close() })
	f.write(t, f.srcImg, "the source", 1)
	if pub, err = publish(t, f.rt, publishReq(f.tgt, f.vol, 2, target)); err != nil {
		t.Fatal(err)
	}
	f.tgtKey = string(pub.GetConnection().GetCredential())
	return f
}

// write writes block n of the image through img, within a bound: a blocklisted
// client's write fails or hangs.
func (f *handoverFixture) write(t *testing.T, img *rbd.Image, who string, n int64) {
	t.Helper()
	if err := tryWrite(img, n); err != nil {
		t.Fatalf("%s's write: %v", who, err)
	}
}

func tryWrite(img *rbd.Image, n int64) error {
	done := make(chan error, 1)
	go func() {
		_, err := img.WriteAt([]byte(strings.Repeat("x", 4096)), n*4096)
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		return errors.New("the write hangs")
	}
}

func (f *handoverFixture) promote(t *testing.T, rt *Runtime) error {
	t.Helper()
	_, err := rt.Promote(t.Context(), promoteReq(f.tgt, f.vol, 2))
	return err
}

// letGo has the source's host let go: its client gives the lock back, and the
// Unpublish carries its word.
func (f *handoverFixture) letGo(t *testing.T, rt *Runtime) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	t.Helper()
	signed, err := letsGo(rt, f.src, f.vol)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.srcImg.Close()
	return rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.src, VolumeId: f.vol, Epoch: 1, Statements: signed})
}

// targetWrites checks that the target is the writer: its user may write, and its
// client does, taking the lock.
func (f *handoverFixture) targetWrites(t *testing.T) {
	t.Helper()
	if caps := osdCaps(t, f.tgt); !strings.Contains(caps, "allow rwx") {
		t.Fatalf("the target's caps after its Promote: %s", caps)
	}
	img, err := openAs(t, f.tgtKey, f.vol)
	if err != nil {
		t.Fatalf("the target opens the image: %v", err)
	}
	defer func() { _ = img.Close() }()
	f.write(t, img, "the target", 3)
}

// osdCaps returns attachment att's user's osd caps; "" when it is gone.
func osdCaps(t *testing.T, att string) string {
	t.Helper()
	return osdCapsOf(t, rbdconn.User(att, 1))
}

// osdCapsOf returns cephx user's osd caps; "" when it is gone.
func osdCapsOf(t *testing.T, user string) string {
	t.Helper()
	out, info, err := cephtest.Shared(t).Admin(t).MonCommand([]byte(`{"prefix":"auth get","entity":"client.` + user + `","format":"json"}`))
	if err != nil {
		if strings.Contains(err.Error(), "ENOENT") || strings.Contains(info, "failed to find") {
			return ""
		}
		t.Fatalf("auth get: %v (%s)", err, info)
	}
	var users []struct {
		Caps map[string]string `json:"caps"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 {
		t.Fatalf("auth get: %s, %v", out, err)
	}
	return users[0].Caps["osd"]
}

// lockOwners returns the image's exclusive lock owners (client.<gid>).
func (f *handoverFixture) lockOwners(t *testing.T) []string {
	t.Helper()
	ioctx, err := f.rt.cluster.ioctx(f.vol)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	_, lockers, err := imageLockers(ioctx.IOContext)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, c := range lockers {
		out = append(out, c.locker)
	}
	return out
}

// waitNoUser waits until attachment att has no user any more.
func waitNoUser(t *testing.T, att string) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); len(usersOf(t, att)) > 0; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("attachment %s still has the users %v", att, usersOf(t, att))
		}
	}
}

// TestAReleasedSourceHandsOver: the target is authorized to read, and takes no
// lock while the source writes. Its Promote is RELEASE_REQUIRED and leaves the
// source alone until the source's host let go. Then the target writes. The
// source's user is deleted, but only once the target has its caps, and nothing
// is blocklisted.
func TestAReleasedSourceHandsOver(t *testing.T) {
	f := newHandoverFixture(t)
	before, listed := obligationsOf(t, f.rt, f.vol), blocklistOf(t)
	if caps := osdCaps(t, f.tgt); strings.Contains(caps, "rwx") || !strings.Contains(caps, "allow r class-read") {
		t.Fatalf("the staged target's caps: %s, want read-only", caps)
	}
	readerChangesNothing(t, f.rt, f.vol, f.reader(t))
	img, err := openAs(t, f.tgtKey, f.vol)
	if err == nil {
		err = tryWrite(img, 5)
		_ = img.Close()
	}
	if err == nil {
		t.Fatal("the staged target writes")
	}
	owners := f.lockOwners(t)
	for range 2 {
		expectReason(t, f.promote(t, f.rt), eristatus.ReasonReleaseRequired, "Promote beside the source")
	}
	f.write(t, f.srcImg, "the source after the refused Promotes", 6)
	if again := f.lockOwners(t); len(owners) != 1 || !slices.Equal(again, owners) {
		t.Fatalf("the lock moved: %v, then %v", owners, again)
	}
	if caps := osdCaps(t, f.tgt); strings.Contains(caps, "rwx") {
		t.Fatalf("a refused Promote gave the target %s", caps)
	}

	resp, err := f.letGo(t, f.rt)
	if err != nil || resp.GetFenced() || resp.GetOutcome() != flushed {
		t.Fatalf("Unpublish of the source: %v, %v; want it released, flushed", resp, err)
	}
	if osdCaps(t, f.src) == "" {
		t.Fatal("the source's user was deleted while the guest waits for the Promote")
	}
	if err := f.promote(t, f.rt); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	f.targetWrites(t)
	waitNoUser(t, f.src)
	if err := f.promote(t, f.rt); err != nil {
		t.Fatalf("Promote again (a lost answer): %v", err)
	}
	if again := obligationsOf(t, f.rt, f.vol); len(again) != len(before) || !slices.Equal(blocklistOf(t), listed) {
		t.Fatalf("the handover left obligations %+v and the blocklist %v, was %v", again, blocklistOf(t), listed)
	}

	_, err = f.rt.Publish(t.Context(), publishReq(f.src, f.vol, 1, active))
	expectReason(t, err, eristatus.ReasonStaleEpoch, "Publish of the old source")
	_, err = f.rt.AuthorizeHost(t.Context(), bindReq(publishReq(f.src, f.vol, 1, active)))
	expectCode(t, err, codes.NotFound, "AuthorizeHost of the old source")
	pub, err := publishBound(f.rt, publishReq(f.tgt, f.vol, 2, active))
	if err != nil || string(pub.GetConnection().GetCredential()) != f.tgtKey {
		t.Fatalf("Publish and AuthorizeHost of the promoted target as ACTIVE: %v; want its credential", err)
	}
}

// TestAFencedSourceHandsOver: without the source's word a Fence ends it, and the
// target takes over from there. The source's late word ends the exclusion.
func TestAFencedSourceHandsOver(t *testing.T) {
	f := newHandoverFixture(t)
	clients, err := clientsOf(f.rt, f.src, f.vol)
	if err != nil || len(clients) == 0 {
		t.Fatalf("the source's clients: %v, %v", clients, err)
	}
	fence(t, f.rt, f.vol, "Handover")
	if err := tryWrite(f.srcImg, 2); err == nil {
		t.Fatal("the source still writes after the Fence")
	}
	if err := f.promote(t, f.rt); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	f.targetWrites(t)
	if n := len(obligationsOf(t, f.rt, f.vol)); n == 0 {
		t.Fatal("no fence obligation cuts the source's client off")
	}
	_ = f.srcImg.Close()
	// The entry is for whoever has the credential: only that no client is left ends it.
	signed, err := saysOf(f.rt, f.src, f.vol, &corev1alpha1.ReleaseStatement{Outcome: unsure, Settled: true, Clients: clients, NoClientLeft: true})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := f.rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.src, VolumeId: f.vol, Epoch: 1, Statements: signed})
	if err != nil || !resp.GetFenced() || resp.GetOutcome() != unsure {
		t.Fatalf("Unpublish of the fenced source: %v, %v; want it fenced, unsure", resp, err)
	}
	if obs := obligationsOf(t, f.rt, f.vol); len(obs) != 0 {
		t.Fatalf("obligations after the source's word: %+v", obs)
	}
	listed := listedUntil(t)
	if entry := clientEntry(addressOf(t, f.srcKey)); !listed[entry].IsZero() {
		t.Errorf("%s is still blocklisted", entry)
	}
	f.targetWrites(t)
	// FLUSHED makes good for UNSURE, and nothing takes it back.
	for _, outcome := range []corev1alpha1.ReleaseOutcome{flushed, unsure} {
		if signed, err = says(f.rt, f.src, f.vol, outcome, true, clients...); err != nil {
			t.Fatal(err)
		}
		resp, err := f.rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.src, VolumeId: f.vol, Epoch: 1, Statements: signed})
		if err != nil || resp.GetOutcome() != flushed {
			t.Fatalf("Unpublish with a later %v: %v, %v; want flushed", outcome, resp, err)
		}
		again, err := f.rt.Promote(t.Context(), promoteReq(f.tgt, f.vol, 2))
		if w := again.GetPreviousWriter(); err != nil || w.GetAttachmentId() != f.src || !w.GetFenced() || w.GetOutcome() != flushed {
			t.Fatalf("Promote again: %v, %v; want the source, fenced and flushed", w, err)
		}
	}
}

// TestAHandoverAfterACrash: a provider that dies at any step of a handover
// leaves what a new provider finishes with the same calls. Nothing is
// blocklisted, and no user of the source is left.
func TestAHandoverAfterACrash(t *testing.T) {
	for _, point := range []string{"rbdruntime.release.recorded", "rbdruntime.grant.given", "rbdruntime.promote.recorded", "rbdruntime.release.deleted"} {
		t.Run(point, func(t *testing.T) {
			f := newHandoverFixture(t)
			listed := blocklistOf(t)
			hit := make(chan struct{}, 8)
			t.Cleanup(faults.Set(point, func() error { hit <- struct{}{}; return errors.New("crash") }))
			signed, err := letsGo(f.rt, f.src, f.vol)
			if err != nil {
				t.Fatal(err)
			}
			_ = f.srcImg.Close()
			unpub := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.src, VolumeId: f.vol, Epoch: 1, Statements: signed}
			if _, err := f.rt.Unpublish(t.Context(), unpub); err == nil {
				err = f.promote(t, f.rt)
				if point != "rbdruntime.release.deleted" && err == nil {
					t.Fatal("the handover passed its fault")
				}
			}
			select {
			case <-hit:
			case <-time.After(30 * time.Second):
				t.Fatal("the fault was not reached")
			}
			faults.Set(point, func() error { return nil })
			f.rt = newRuntime(t)
			// Whatever the crash left: a delayed call brings nobody back.
			if _, err := publishBound(f.rt, publishReq(f.src, f.vol, 1, active)); err == nil {
				t.Fatal("the source came back after the crash")
			}
			if _, err := f.rt.Unpublish(t.Context(), unpub); err != nil {
				t.Fatalf("Unpublish after the crash: %v", err)
			}
			if err := f.promote(t, f.rt); err != nil {
				t.Fatalf("Promote after the crash: %v", err)
			}
			f.targetWrites(t)
			f.rt.reapAll(t.Context())
			waitNoUser(t, f.src)
			if again := blocklistOf(t); !slices.Equal(again, listed) {
				t.Fatalf("the blocklist is %v, was %v", again, listed)
			}
		})
	}
}

// TestAnAbortedMigrationLeavesTheSource: the target is released, and the source
// keeps its user, its lock and its writes, also after a refused Promote.
func TestAnAbortedMigrationLeavesTheSource(t *testing.T) {
	f := newHandoverFixture(t)
	expectReason(t, f.promote(t, f.rt), eristatus.ReasonReleaseRequired, "Promote beside the source")
	owners := f.lockOwners(t)
	if err := unpublish(f.rt, f.tgt, f.vol); err != nil {
		t.Fatal(err)
	}
	if osdCaps(t, f.tgt) != "" || osdCaps(t, f.src) == "" {
		t.Fatal("the abort left the target's user, or deleted the source's")
	}
	f.write(t, f.srcImg, "the source after the abort", 7)
	if again := f.lockOwners(t); !slices.Equal(again, owners) {
		t.Fatalf("the source's lock after the abort: %v, was %v", again, owners)
	}
	if again := authorize(t, f.rt, bindReq(publishReq(f.src, f.vol, 1, active))); again != f.srcKey {
		t.Fatal("the abort changed the source's credential")
	}
}

// TestAPromoteThatNobodyEndsTheSourceFor: an incident, and a host in another
// generation than the target's, refuse the Promote before RELEASE_REQUIRED, so that
// nobody ends the source for it.
func TestAPromoteThatNobodyEndsTheSourceFor(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	src, tgt := publishReq(newAttachmentID(), id, 1, active), publishReq(newAttachmentID(), id, 2, target)
	holderAt(t, rt, src, testHostAddr)
	t.Cleanup(func() { _ = unpublish(rt, tgt.GetAttachmentId(), id) })
	if _, err := rt.Publish(t.Context(), tgt); err != nil {
		t.Fatal(err)
	}
	bound := bindReq(tgt)
	authorize(t, rt, bound)
	promoteOn := func(host *corev1alpha1.HostIncarnation) error {
		_, err := rt.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{AttachmentId: tgt.GetAttachmentId(), VolumeId: id, Epoch: 2, Host: host, BindingRevision: 1})
		return err
	}
	promote := func() error { return promoteOn(bound.GetHost()) }
	expectReason(t, promote(), eristatus.ReasonReleaseRequired, "Promote beside the source")
	restarted := testHost()
	restarted.Generation = "gen-" + randHex(4)
	expectReason(t, promoteOn(restarted), eristatus.ReasonHostNotAuthorized, "Promote on the host after a restart, beside the source")
	end := openIncident(rt)(t, "Volume", id, nil)
	expectReason(t, promote(), eristatus.ReasonIntegrityIncident, "Promote under an incident, beside the source")
	end()
	if err := unpublish(rt, src.GetAttachmentId(), id); err != nil {
		t.Fatal(err)
	}
	expectReason(t, promoteOn(restarted), eristatus.ReasonHostNotAuthorized, "Promote on the host after a restart")
	if caps := osdCaps(t, tgt.GetAttachmentId()); strings.Contains(caps, "rwx") {
		t.Fatalf("the refused Promote gave the target %s", caps)
	}
}

// TestARefusedPromoteLeavesAKnownWriter: a Promote that is refused after it gave
// the caps takes them back, but a client that got its ticket in between goes on
// writing. The record knows it: nobody else gets write access until the target's
// host lets go of that client, or a Fence cuts it off.
func TestARefusedPromoteLeavesAKnownWriter(t *testing.T) {
	f := newHandoverFixture(t)
	releaseLater(t, f.rt, f.vol)
	if _, err := f.letGo(t, f.rt); err != nil {
		t.Fatal(err)
	}
	var w *writer
	end := func() {}
	reset := faults.Set("rbdruntime.grant.given", func() error {
		end = openIncident(f.rt)(t, "Volume", f.vol, nil)
		w = writerAs(t, f.tgtKey, f.vol)
		return w.write()
	})
	err := f.promote(t, f.rt)
	reset()
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "Promote under an incident recorded meanwhile")
	end()
	if caps := osdCaps(t, f.tgt); strings.Contains(caps, "rwx") {
		t.Fatalf("the refused Promote left the target %s", caps)
	}
	if err := w.write(); err != nil {
		t.Fatalf("the ticket from between is not good any more (%v): the test shows nothing", err)
	}

	next := publishReq(newAttachmentID(), f.vol, 3, active)
	t.Cleanup(func() { _ = unpublish(f.rt, next.GetAttachmentId(), f.vol) })
	if _, err := f.rt.Publish(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	refused := func(when string) {
		t.Helper()
		_, err := f.rt.AuthorizeHost(t.Context(), bindReq(next))
		expectReason(t, err, eristatus.ReasonReleaseRequired, "AuthorizeHost of the next holder "+when)
	}
	refused("beside the target")
	for _, outcome := range []corev1alpha1.ReleaseOutcome{flushed, neverStaged} {
		signed, err := says(f.rt, f.tgt, f.vol, outcome, true)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.tgt, VolumeId: f.vol, Epoch: 2, Statements: signed})
		expectReason(t, err, eristatus.ReasonReleaseRequired, "Unpublish of the target with a statement that leaves the client out")
	}
	refused("after the refused Unpublish")
	// The target may write: to exclude its host, its address is needed.
	if rec, _ := recordOf(t, f.rt, f.vol); !rec.Attachments[f.tgt].couldWrite() {
		t.Fatal("the record takes the target for a reader")
	}
	if _, err := f.rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 2, Reason: "Manual"}); err != nil {
		t.Fatal(err)
	}
	w.expectCutOff(t, "the Fence of the target")
	// It is no previous writer: no guest got its device.
	if rec, _ := recordOf(t, f.rt, f.vol); len(rec.Tracker.Writers) != 1 || rec.Tracker.Writers[0].ID != f.src {
		t.Fatalf("writers %+v, want the source", rec.Tracker.Writers)
	}
	authorize(t, f.rt, bindReq(next))
}

// TestARebindNeedsTheHostsWord: a newer binding changes nothing without the
// statement of the host on record, and blocklists nobody with it.
func TestARebindNeedsTheHostsWord(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	listed := blocklistOf(t)
	old := authorize(t, rt, f.req)
	img := lockerWriter(t, old, f.vol)
	next := rebound(f.req)
	f.refused(t, next, eristatus.ReasonReleaseRequired, "a newer binding without a statement")
	doubt, err := says(rt, f.att, f.vol, unsure, true)
	if err != nil {
		t.Fatal(err)
	}
	next.Statements = doubt
	f.refused(t, next, eristatus.ReasonReleaseRequired, "a newer binding with a statement that leaves out the client")
	if err := tryWrite(img, 2); err != nil {
		t.Fatalf("the running client's write after the refusals: %v", err)
	}
	if again := authorize(t, rt, f.req); again != old {
		t.Fatal("the refused rebind changed the credential")
	}
	next = letGoFor(t, rt, next)
	_ = img.Close()
	fresh := authorize(t, rt, next)
	next.Statements = nil
	if again := authorize(t, rt, next); again != fresh || credentialWorks(t, rt, f.att, []byte(old)) {
		t.Fatal("the repeat needs a statement, or the earlier credential still works")
	}
	if rec, _ := recordOf(t, rt, f.vol); len(rec.Attachments[f.att].Clients) != 0 {
		t.Fatalf("the new binding answers for the clients %v of the earlier", rec.Attachments[f.att].Clients)
	}
	if again := blocklistOf(t); !slices.Equal(again, listed) {
		t.Fatalf("the rebind blocklisted: %v, was %v", again, listed)
	}
	// The earlier host flushed. The one that has it now said nothing.
	fence(t, rt, f.vol, "Manual")
	resp, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.att, VolumeId: f.vol, Epoch: 1})
	if err != nil || !resp.GetFenced() || resp.GetOutcome() != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED {
		t.Fatalf("Unpublish after the Fence of the second host: %v, %v; want it fenced, its outcome unknown", resp, err)
	}
}

// TestNobodyWritesBesideAnUnfinishedFence: a Fence that dies at any step leaves
// the volume without a new writer, also after a restart, until it is repeated.
func TestNobodyWritesBesideAnUnfinishedFence(t *testing.T) {
	for _, c := range []struct {
		point  string
		writes bool // the old holder writes on at that step
	}{
		{point: "rbdruntime.entries.recorded", writes: true},
		{point: "rbdruntime.entries.added"},
		{point: "rbdruntime.cut.blocked"},
		{point: "rbdruntime.cut.revoked"},
	} {
		for _, mode := range []corev1alpha1.GrantMode{target, active} {
			t.Run(c.point+" "+mode.String(), func(t *testing.T) {
				rt := newRuntime(t)
				id := newReadyVolume(t, rt)
				releaseLater(t, rt, id)
				old, next := publishReq(newAttachmentID(), id, 1, active), publishReq(newAttachmentID(), id, 2, mode)
				t.Cleanup(func() { _ = unpublish(rt, old.GetAttachmentId(), id) })
				if _, err := rt.Publish(t.Context(), old); err != nil {
					t.Fatal(err)
				}
				w := writerAs(t, authorize(t, rt, bindReq(old)), id)
				if mode == target {
					holderAt(t, rt, next, testHostAddr)
				} else if _, err := rt.Publish(t.Context(), next); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = unpublish(rt, next.GetAttachmentId(), id) })
				takeOver := func(rt *Runtime) error {
					if mode == target {
						_, err := rt.Promote(t.Context(), promoteReq(next.GetAttachmentId(), id, 2))
						return err
					}
					_, err := rt.AuthorizeHost(t.Context(), bindReq(next))
					return err
				}
				req := hostLost(id, 1)
				reset := faults.Set(c.point, func() error { return errors.New("crash") })
				t.Cleanup(reset)
				if _, err := rt.Fence(t.Context(), req); err == nil {
					t.Fatal("Fence passed its fault")
				}
				for _, rt := range []*Runtime{rt, newRuntime(t)} {
					if err := takeOver(rt); status.Code(err) != codes.Unavailable && eristatus.Reason(err) != eristatus.ReasonReleaseRequired {
						t.Fatalf("the next writer beside a Fence that is not finished: %v, want RELEASE_REQUIRED or Unavailable", err)
					}
				}
				if err := w.write(); c.writes && err != nil {
					t.Fatalf("the old holder is cut off already (%v): the test shows nothing", err)
				}
				reset()
				fenceOK(t, rt, req, "repeated")
				w.expectCutOff(t, "the Fence")
				if err := takeOver(rt); err != nil {
					t.Fatalf("the next writer once the Fence is in effect: %v", err)
				}
			})
		}
	}
}

// TestALateStatementEndsTheBlock: the word of a fenced holder's host that no client
// is left, settled, ends the obligation for its credential's address. The names of
// some clients do not: the entry is for those that nobody saw, too. No word ends
// another holder's obligation.
func TestALateStatementEndsTheBlock(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	first := publishReq(newAttachmentID(), id, 1, active)
	bound := holderAt(t, rt, first, testHostAddr)
	key := authorize(t, rt, bound)
	writerAs(t, key, id)
	writerAs(t, key, id)
	clients, err := clientsOf(rt, first.GetAttachmentId(), id)
	if err != nil || len(clients) != 2 {
		t.Fatalf("the clients %v (%v), want two", clients, err)
	}
	fence(t, rt, id, "HostLost")
	entry := clientEntry(addressOf(t, key))
	b := rt.newFenceBatch(t.Context(), nil, id, "Manual", 1)
	if err := b.add(attachmentHolder("another"), false, "198.18.0.9:0/0"); err != nil {
		t.Fatal(err)
	}
	standing := func() (mine, others []string) {
		t.Helper()
		for _, o := range obligationsOf(t, rt, id) {
			if c, ok := strings.CutPrefix(o.Entry, "addr "); ok && o.Holder == attachmentHolder(first.GetAttachmentId()) {
				mine = append(mine, c)
			} else {
				others = append(others, o.Entry)
			}
		}
		slices.Sort(mine)
		return mine, others
	}
	mine, others := standing()
	if !slices.Equal(mine, []string{entry}) || len(others) != 1 {
		t.Fatalf("after the Fence: %v and %v, want one obligation of the holder, for %s, and another's", mine, others, entry)
	}
	say := func(st *corev1alpha1.ReleaseStatement) error {
		t.Helper()
		signed, err := saysOf(rt, first.GetAttachmentId(), id, st)
		if err != nil {
			t.Fatal(err)
		}
		_, err = rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: first.GetAttachmentId(), VolumeId: id, Epoch: 1, Statements: signed})
		return err
	}
	for what, st := range map[string]*corev1alpha1.ReleaseStatement{
		"that is not settled":    {Outcome: unsure, Clients: clients, NoClientLeft: true},
		"that names the clients": {Outcome: unsure, Clients: clients, Settled: true},
	} {
		if err := say(st); err != nil {
			t.Fatalf("a word %s: %v", what, err)
		}
		if mine, others := standing(); !slices.Equal(mine, []string{entry}) || len(others) != 1 || !blockedNow(t, addressOf(t, key)) {
			t.Fatalf("after a word %s: %v and %v; want both to stand", what, mine, others)
		}
	}
	// A crash between the obligation's end and the entry's: the repeat, or the
	// next audit, removes the entry.
	last := &corev1alpha1.ReleaseStatement{Outcome: unsure, Settled: true, NoClientLeft: true}
	reset := faults.Set("rbdruntime.entries.removing", func() error { return errors.New("crash") })
	err = say(last)
	reset()
	if err == nil {
		t.Fatal("Unpublish passed its fault")
	}
	if _, err := rt.AuditFences(t.Context()); err != nil {
		t.Fatal(err)
	}
	if blockedNow(t, addressOf(t, key)) {
		t.Fatal("the holder's address is still blocklisted")
	}
	if err := say(last); err != nil {
		t.Fatal(err)
	}
	if mine, others := standing(); len(mine) != 0 || len(others) != 1 {
		t.Fatalf("at the end: %v and %v, want another's only", mine, others)
	}
	o, err := rt.readFenceRecord()
	if err != nil {
		t.Fatal(err)
	}
	if last := o.Released[len(o.Released)-1]; last.Evidence != EvidenceHostStatement || !strings.Contains(last.Note, bound.GetHost().GetUid()) {
		t.Fatalf("the release record %+v, want %s of its host", last, EvidenceHostStatement)
	}
}

// TestALatePublishAfterAnUnpublish: whatever order the calls come in, and
// wherever the Unpublish dies, a Publish after it is refused, also on a volume
// that is created only then.
func TestALatePublishAfterAnUnpublish(t *testing.T) {
	rt := newRuntime(t)
	for _, crash := range []bool{false, true} {
		id, att := newVolumeID(t), newAttachmentID()
		if crash {
			reset := faults.Set("rbdruntime.release.recorded", func() error { return errors.New("crash") })
			err := unpublish(rt, att, id)
			reset()
			if err == nil {
				t.Fatal("Unpublish passed its fault")
			}
		} else if err := unpublish(rt, att, id); err != nil {
			t.Fatal(err)
		}
		if ids, err := rt.volumeIDs(); err != nil || slices.Contains(ids, id) {
			t.Fatalf("a volume that does not exist is listed: %v", err)
		}
		_, err := rt.Publish(t.Context(), publishReq(att, id, 1, active))
		expectCode(t, err, codes.NotFound, "Publish on a volume that does not exist")
		if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
			t.Fatal(err)
		}
		deleteLater(t, rt, id)
		_, err = rt.Publish(t.Context(), publishReq(att, id, 1, active))
		expectReason(t, err, eristatus.ReasonConflict, "the Publish that the Unpublish overtook")
		if _, err := publish(t, rt, publishReq(newAttachmentID(), id, 2, active)); err != nil {
			t.Fatalf("Publish of the next attachment: %v", err)
		}
	}
}

// TestNoPlannedOperationBlocklists: no user is deleted with a blocklist entry,
// not even one that is left over, or whose client is still there.
func TestNoPlannedOperationBlocklists(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	_, seq, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	listed := blocklistOf(t)
	unchanged := func(after string) {
		t.Helper()
		if again := blocklistOf(t); !slices.Equal(again, listed) {
			t.Fatalf("%s blocklisted: %v, was %v", after, again, listed)
		}
		if _, again, err := rt.FenceObligations(t.Context()); err != nil || again != seq {
			t.Fatalf("%s left an obligation: seq %d, was %d (%v)", after, again, seq, err)
		}
	}
	// A user nobody was given the key of.
	reset := faults.Set("rbdruntime.authorize.created", func() error { return errors.New("crash") })
	if _, err := rt.AuthorizeHost(t.Context(), f.req); err == nil {
		t.Fatal("AuthorizeHost passed its fault")
	}
	reset()
	writerAs(t, authorize(t, rt, f.req), f.vol)
	unchanged("AuthorizeHost after one that died")
	// The user that vanished, its client running.
	if err := c.RemoveUser(usersOf(t, f.att)[0]); err != nil {
		t.Fatal(err)
	}
	next := authorize(t, rt, f.req)
	unchanged("AuthorizeHost after its user vanished")
	if rec, _ := recordOf(t, rt, f.vol); len(rec.Attachments[f.att].Clients) == 0 {
		t.Fatal("the record forgot the client of the user that vanished")
	}
	writerAs(t, next, f.vol)
	writerAs(t, rebind(t, rt, rebound(f.req)), f.vol)
	unchanged("a newer binding")
	if err := unpublish(rt, f.att, f.vol); err != nil {
		t.Fatal(err)
	}
	unchanged("Unpublish")
	// Left over: a failed auth rm, say.
	key := c.NewUser(t, rbdconn.User(f.att, 1), f.vol)
	writerAs(t, rbdconn.User(f.att, 1)+":"+key+":127.66.77.88", f.vol)
	if err := deleteVolume(rt, f.vol); err != nil {
		t.Fatal(err)
	}
	if users := usersOf(t, f.att); len(users) != 0 {
		t.Fatalf("DeleteVolume left the users %v", users)
	}
	unchanged("DeleteVolume")
}

// TestAStatementEndsNothingOfOthers: the clients in a statement are names its
// host chose. One that names the client of another host's attachment, of the same
// volume or another, lifts nothing: not that attachment's obligation, nor its
// blocklist entry, nor its place on record.
func TestAStatementEndsNothingOfOthers(t *testing.T) {
	rt := newRuntime(t)
	mine, theirs := newReadyVolume(t, rt), newReadyVolume(t, rt)
	releaseLater(t, rt, mine)
	releaseLater(t, rt, theirs)
	type held struct {
		req     *volumeruntimev1alpha1.PublishRequest
		address netip.Addr
		clients []string
	}
	hold := func(id string, epoch int64) held {
		t.Helper()
		h := held{req: publishReq(newAttachmentID(), id, epoch, active)}
		credential := authorize(t, rt, holderAt(t, rt, h.req, testHostAddr))
		h.address = addressOf(t, credential)
		writerAs(t, credential, id)
		var err error
		if h.clients, err = clientsOf(rt, h.req.GetAttachmentId(), id); err != nil || len(h.clients) != 1 {
			t.Fatalf("the clients %v (%v), want one", h.clients, err)
		}
		return h
	}
	a, other := hold(mine, 1), hold(theirs, 1)
	fence(t, rt, mine, "Manual")
	fence(t, rt, theirs, "Manual")
	b := hold(mine, 2) // Runs, on the volume of a.
	say := func(clients ...string) {
		t.Helper()
		signed, err := says(rt, a.req.GetAttachmentId(), mine, unsure, true, clients...)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: a.req.GetAttachmentId(), VolumeId: mine, Epoch: 1, Statements: signed}); err != nil {
			t.Fatal(err)
		}
	}
	before, _ := recordOf(t, rt, mine)
	say(other.clients[0], clientEntry(other.address), b.clients[0], clientEntry(b.address))
	stands := func(id string, h held) {
		t.Helper()
		if obs := obligationsOf(t, rt, id); len(obs) != 1 || obs[0].Holder != attachmentHolder(h.req.GetAttachmentId()) || !obs[0].Installed {
			t.Fatalf("obligations %+v, want the one of %s, installed", obs, h.req.GetAttachmentId())
		}
		if !blockedNow(t, h.address) {
			t.Fatalf("%s is not blocklisted any more", h.address)
		}
	}
	stands(mine, a)
	stands(theirs, other)
	after, _ := recordOf(t, rt, mine)
	if was, is := before.Attachments[b.req.GetAttachmentId()], after.Attachments[b.req.GetAttachmentId()]; !reflect.DeepEqual(was, is) {
		t.Fatalf("the running holder's record: %+v, was %+v", is, was)
	}
	// b fenced as well: a's word is not b's.
	fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: mine, UpToEpoch: 2, Reason: "Manual"}, "of the second holder")
	say(a.clients[0], clientEntry(a.address), b.clients[0], clientEntry(b.address))
	stands(mine, b)
	stands(theirs, other)
	if blockedNow(t, a.address) {
		t.Fatalf("%s is still blocklisted: the test shows nothing", a.address)
	}
}

// TestAStatementIsAboutOneVolume: an attachment id may come back on another
// volume (nothing here forbids it), with a user of the same name. Its credential has
// another address all the same. The host's word about the first volume ends the first
// volume's obligation, and the second one's client stays excluded.
func TestAStatementIsAboutOneVolume(t *testing.T) {
	rt := newRuntime(t)
	first, second := newReadyVolume(t, rt), newReadyVolume(t, rt)
	releaseLater(t, rt, first)
	releaseLater(t, rt, second)
	att := newAttachmentID()
	hold := func(id string) netip.Addr {
		t.Helper()
		credential := authorize(t, rt, holderAt(t, rt, publishReq(att, id, 1, active), testHostAddr))
		writerAs(t, credential, id)
		return addressOf(t, credential)
	}
	one := hold(first)
	fence(t, rt, first, "Manual")
	// As after an incident: else the second one's user gets another name.
	if err := cephtest.Shared(t).RemoveUser(rbdconn.User(att, 1)); err != nil {
		t.Fatal(err)
	}
	two := hold(second)
	fence(t, rt, second, "Manual")
	if a, b := obligationOf(t, rt, first, attachmentHolder(att)), obligationOf(t, rt, second, attachmentHolder(att)); one == two || a.Entry != clientKey(one) || b.Entry != clientKey(two) {
		t.Fatalf("obligations %+v and %+v, want one for %s and one for %s", a, b, one, two)
	}
	signed, err := saysOf(rt, att, first, &corev1alpha1.ReleaseStatement{Outcome: unsure, Settled: true, NoClientLeft: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: first, Epoch: 1, Statements: signed}); err != nil {
		t.Fatal(err)
	}
	if left := obligationsOf(t, rt, first); len(left) != 0 || blockedNow(t, one) {
		t.Fatalf("the first volume still owes %+v: the test shows nothing", left)
	}
	if o := obligationOf(t, rt, second, attachmentHolder(att)); !o.Installed || !blockedNow(t, two) {
		t.Fatalf("the second volume owes %+v; want its client excluded as before", o)
	}
}
