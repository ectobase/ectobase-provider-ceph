// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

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
	signed, err := says(f.rt, f.src, f.vol, unsure, true, clients...)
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
	for _, c := range clients {
		if _, ok := listed[c]; ok {
			t.Errorf("%s is still blocklisted", c)
		}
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

// TestPromoteOnAFencedHost: a host-wide fence on the target's host refuses the
// Promote before RELEASE_REQUIRED, so that nobody ends the source for it; an
// incident does too.
func TestPromoteOnAFencedHost(t *testing.T) {
	rt := newRuntime(t)
	id, addr := newReadyVolume(t, rt), lostAddr()
	releaseLater(t, rt, id)
	src, tgt := publishReq(newAttachmentID(), id, 1, active), publishReq(newAttachmentID(), id, 2, target)
	holderAt(t, rt, src, testHostAddr)
	bound := holderAt(t, rt, tgt, addr)
	promote := func() error {
		_, err := rt.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{AttachmentId: tgt.GetAttachmentId(), VolumeId: id, Epoch: 2, Host: bound.GetHost(), BindingRevision: 1})
		return err
	}
	expectReason(t, promote(), eristatus.ReasonReleaseRequired, "Promote beside the source")
	end := openIncident(rt)(t, "Volume", id, nil)
	expectReason(t, promote(), eristatus.ReasonIntegrityIncident, "Promote under an incident, beside the source")
	end()
	other := newReadyVolume(t, rt)
	releaseLater(t, rt, other)
	fence(t, rt, other, "HostLost", addr)
	expectReason(t, promote(), eristatus.ReasonHostNotAuthorized, "Promote on a fenced host, beside the source")
	if err := unpublish(rt, src.GetAttachmentId(), id); err != nil {
		t.Fatal(err)
	}
	expectReason(t, promote(), eristatus.ReasonHostNotAuthorized, "Promote on a fenced host")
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
	lost := lostAddr()
	for _, c := range []struct {
		point string
		// recorded: the watermark is on record, but not the exclusion of the host.
		recorded bool
	}{
		{point: "rbdruntime.revoke.ended"},
		{point: "rbdruntime.entries.recorded"},
		{point: "rbdruntime.entries.added"},
		{point: "rbdruntime.fence.recorded", recorded: true},
	} {
		for _, mode := range []corev1alpha1.GrantMode{target, active} {
			t.Run(c.point+" "+mode.String(), func(t *testing.T) {
				rt := newRuntime(t)
				id := newReadyVolume(t, rt)
				releaseLater(t, rt, id)
				old, next := publishReq(newAttachmentID(), id, 1, active), publishReq(newAttachmentID(), id, 2, mode)
				bound := bindReq(old)
				holderAt(t, rt, old, testHostAddr)
				w := writerAs(t, authorize(t, rt, bound), id)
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
				req := lostHost(id, 1, lost)
				// The host is at another address than the Fence names, so only the
				// operator's word ends it (the last Fence).
				reset := faults.Set(c.point, func() error { return errors.New("crash") })
				t.Cleanup(reset)
				if _, err := rt.Fence(t.Context(), req); err == nil {
					t.Fatal("Fence passed its fault")
				}
				reset()
				for _, rt := range []*Runtime{rt, newRuntime(t)} {
					err := takeOver(rt)
					if c.recorded {
						expectCode(t, err, codes.Unavailable, "the next writer beside a Fence that is not in effect")
						_, err = rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: old.GetAttachmentId(), VolumeId: id, Epoch: 1})
						expectCode(t, err, codes.Unavailable, "Unpublish of a holder whose Fence is not in effect")
					} else {
						expectReason(t, err, eristatus.ReasonReleaseRequired, "the next writer beside a Fence that is not on record")
					}
				}
				_, err := rt.Fence(t.Context(), req)
				expectReason(t, err, eristatus.ReasonHostAddressesRequired, "the repeated Fence, which does not name the host's address")
				expectCode(t, takeOver(rt), codes.Unavailable, "the next writer beside it")
				vouched := proto.CloneOf(req)
				vouched.HostExclusionRequired = false
				fenceOK(t, rt, vouched, "with the operator's word")
				w.expectCutOff(t, "the Fence")
				if err := takeOver(rt); err != nil {
					t.Fatalf("the next writer once the Fence is in effect: %v", err)
				}
			})
		}
	}
}

// TestALateStatementEndsWhatItNames: the word of a fenced holder's host ends the
// obligations of the clients it names, if it is settled. It ends no other
// client's, no other holder's, and none for the whole host.
func TestALateStatementEndsWhatItNames(t *testing.T) {
	rt := newRuntime(t)
	id, host := newReadyVolume(t, rt), lostAddr()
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
	// Another holder owes an entry for the same client, as an operator's fence
	// of its host by hand would.
	fence(t, rt, id, "HostLost", host)
	b := rt.newFenceBatch(t.Context(), nil, id, "Manual", 1)
	if err := b.add(attachmentHolder("another"), false, clients[0]); err != nil {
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
	if !slices.Equal(mine, clients) || len(others) != 2 {
		t.Fatalf("after the Fence: %v and %v, want an obligation of both clients, the host's and another holder's", mine, others)
	}
	say := func(outcome corev1alpha1.ReleaseOutcome, settled bool, left []string, clients ...string) {
		t.Helper()
		signed, err := says(rt, first.GetAttachmentId(), id, outcome, settled, clients...)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: first.GetAttachmentId(), VolumeId: id, Epoch: 1, Statements: signed}); err != nil {
			t.Fatal(err)
		}
		mine, others := standing()
		if !slices.Equal(mine, left) || len(others) != 2 {
			t.Fatalf("after %v, settled %v, of %v: %v and %v, want %v and the same others", outcome, settled, clients, mine, others, left)
		}
	}
	say(unsure, false, clients, clients...)
	say(unsure, true, clients[1:], clients[0])
	if until := listedUntil(t)[clients[0]]; !untilCephLatest(until) {
		t.Fatal("the entry another holder needs is gone")
	}
	// A crash between the obligation's end and the entry's: the repeat, or the
	// next audit, removes the entry.
	reset := faults.Set("rbdruntime.entries.removing", func() error { return errors.New("crash") })
	signed, err := says(rt, first.GetAttachmentId(), id, unsure, true, clients...)
	if err != nil {
		t.Fatal(err)
	}
	_, err = rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: first.GetAttachmentId(), VolumeId: id, Epoch: 1, Statements: signed})
	reset()
	if err == nil {
		t.Fatal("Unpublish passed its fault")
	}
	if _, err := rt.AuditFences(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, ok := listedUntil(t)[clients[1]]; ok {
		t.Fatal("the second client is still blocklisted")
	}
	say(unsure, true, nil, clients...)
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
	writerAs(t, rbdconn.User(f.att, 1)+":"+key, f.vol)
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
		clients []string
	}
	hold := func(id string, epoch int64) held {
		t.Helper()
		h := held{req: publishReq(newAttachmentID(), id, epoch, active)}
		writerAs(t, authorize(t, rt, holderAt(t, rt, h.req, testHostAddr)), id)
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
	say(other.clients[0], b.clients[0])
	stands := func(id string, h held) {
		t.Helper()
		if obs := obligationsOf(t, rt, id); len(obs) != 1 || obs[0].Holder != attachmentHolder(h.req.GetAttachmentId()) || !obs[0].Installed {
			t.Fatalf("obligations %+v, want the one of %s, installed", obs, h.req.GetAttachmentId())
		}
		if !untilCephLatest(listedUntil(t)[h.clients[0]]) {
			t.Fatalf("%s is not blocklisted any more", h.clients[0])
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
	say(append(slices.Clone(a.clients), b.clients...)...)
	stands(mine, b)
	stands(theirs, other)
	if _, ok := listedUntil(t)[a.clients[0]]; ok {
		t.Fatalf("%s is still blocklisted: the test shows nothing", a.clients[0])
	}
}

// TestAStatementIsAboutOneVolume: an attachment id may come back on another
// volume (nothing here forbids it), with a user of the same name. A Fence there
// excludes the first one's client too, as its monitor session bears that name. The
// host's word about the first volume then ends the first volume's obligation, and
// the client stays excluded for the second.
func TestAStatementIsAboutOneVolume(t *testing.T) {
	rt := newRuntime(t)
	first, second := newReadyVolume(t, rt), newReadyVolume(t, rt)
	releaseLater(t, rt, first)
	releaseLater(t, rt, second)
	att := newAttachmentID()
	hold := func(id string) {
		t.Helper()
		writerAs(t, authorize(t, rt, holderAt(t, rt, publishReq(att, id, 1, active), testHostAddr)), id)
	}
	hold(first)
	clients, err := clientsOf(rt, att, first)
	if err != nil || len(clients) != 1 {
		t.Fatalf("the clients %v (%v), want one", clients, err)
	}
	fence(t, rt, first, "Manual")
	// As after an incident: else the second one's user gets another name.
	if err := cephtest.Shared(t).RemoveUser(rbdconn.User(att, 1)); err != nil {
		t.Fatal(err)
	}
	hold(second)
	fence(t, rt, second, "Manual")
	owes := func(id string) []FenceObligation {
		t.Helper()
		var out []FenceObligation
		for _, o := range obligationsOf(t, rt, id) {
			if o.Entry == "addr "+clients[0] {
				out = append(out, o)
			}
		}
		return out
	}
	if len(owes(first)) != 1 || len(owes(second)) != 1 {
		t.Fatalf("both volumes have to owe the entry of %s: %+v, %+v", clients[0], owes(first), owes(second))
	}
	signed, err := says(rt, att, first, unsure, true, clients...)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: first, Epoch: 1, Statements: signed}); err != nil {
		t.Fatal(err)
	}
	if got := owes(first); len(got) != 0 {
		t.Fatalf("the first volume still owes %+v: the test shows nothing", got)
	}
	if got := owes(second); len(got) != 1 || !got[0].Installed || !untilCephLatest(listedUntil(t)[clients[0]]) {
		t.Fatalf("the second volume owes %+v, the client is listed until %v; want it excluded as before", got, listedUntil(t)[clients[0]])
	}
}
