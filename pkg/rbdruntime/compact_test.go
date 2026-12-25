// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// rawRecord reads volume id's record object.
func rawRecord(t testing.TB, rt *Runtime, id string) []byte {
	t.Helper()
	ns, oid := recordRef(id)
	ioctx, err := rt.cluster.ioctx(ns)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	st, err := ioctx.Stat(oid)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, st.Size)
	if n, err := ioctx.Read(oid, b, 0); err != nil || n != len(b) {
		t.Fatalf("reading the record: %d of %d bytes, %v", n, len(b), err)
	}
	return b
}

// changeRecord changes volume id's record under its lock.
func changeRecord(t testing.TB, rt *Runtime, id string, change func(*record)) {
	t.Helper()
	if err := rt.store.withLock(t.Context(), id, func(l *locked) error {
		change(l.rec)
		return l.save(l.rec)
	}); err != nil {
		t.Fatal(err)
	}
}

func attachmentsOf(t testing.TB, rt *Runtime, id string) []string {
	t.Helper()
	rec, _ := recordOf(t, rt, id)
	return slices.Sorted(maps.Keys(rec.Attachments))
}

// nextEpoch publishes and authorizes a new attachment at epoch.
func nextEpoch(t testing.TB, rt *Runtime, id string, epoch int64) (att string) {
	t.Helper()
	att = newAttachmentID()
	if _, err := publishBound(rt, publishReq(att, id, epoch, active)); err != nil {
		t.Fatalf("epoch %d: %v", epoch, err)
	}
	return att
}

func fenceUpTo(t testing.TB, rt *Runtime, id string, epoch int64) {
	t.Helper()
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: epoch, Reason: "HostLost"}); err != nil {
		t.Fatal(err)
	}
}

func unpublishOK(t testing.TB, rt *Runtime, att, id string) {
	t.Helper()
	if err := unpublish(rt, att, id); err != nil {
		t.Fatalf("Unpublish of %s: %v", att, err)
	}
}

// TestARecordStaysSmall: what ended attachments leave does not pile up, however they
// ended: released by the host, fenced and their block released since, or a migration
// target that was rolled back.
func TestARecordStaysSmall(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	for epoch := int64(1); epoch <= 21; epoch += 3 {
		unpublishOK(t, rt, nextEpoch(t, rt, id, epoch), id)

		lost := nextEpoch(t, rt, id, epoch+1)
		back := newAttachmentID()
		if _, err := publishBound(rt, publishReq(back, id, epoch+2, target)); err != nil {
			t.Fatal(err)
		}
		unpublishOK(t, rt, back, id)
		fenceUpTo(t, rt, id, epoch+2)
		unpublishOK(t, rt, lost, id)
		releaseWhere(t, rt.cfg, func(o FenceObligation) bool { return o.Volume == id })
	}
	last := nextEpoch(t, rt, id, 100)
	rec, _ := recordOf(t, rt, id)
	// Before it, the last two writers.
	if len(rec.Attachments) != 3 || rec.Attachments[last] == nil {
		t.Errorf("%d attachments are on record: %v, want this one and the last two writers", len(rec.Attachments), slices.Sorted(maps.Keys(rec.Attachments)))
	}
	if len(rec.Tracker.ReleasedIDs) != 2 || len(rec.Tracker.ReleasedTargets) != 0 {
		t.Errorf("tombstones: %v, and of targets %v; want those of the last two writers", rec.Tracker.ReleasedIDs, rec.Tracker.ReleasedTargets)
	}
	unpublishOK(t, rt, last, id)
}

// TestWhatKeepsAnEndedAttachment: each reason alone.
func TestWhatKeepsAnEndedAttachment(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	blocked := nextEpoch(t, rt, id, 1)
	fenceUpTo(t, rt, id, 1)
	unpublishOK(t, rt, blocked, id)
	kept := nextEpoch(t, rt, id, 2)
	fenceUpTo(t, rt, id, 2)
	unpublishOK(t, rt, kept, id)
	of, _ := recordOf(t, rt, id)
	free := netip.MustParseAddr("127.64.0.1")
	rows := []struct {
		name   string
		att    string
		change func(rec *record, a *attachment)
		stays  bool
	}{
		{"nothing", "att-x", func(*record, *attachment) {}, false},
		{"it is not released", "att-x", func(_ *record, a *attachment) { a.Released = false }, true},
		{"its epoch is not over", "att-x", func(rec *record, a *attachment) { a.Epoch = rec.Tracker.Active }, true},
		{"its epoch is fenced", "att-x", func(rec *record, a *attachment) { a.Epoch = 60; rec.Tracker.FencedUpTo = 60 }, false},
		{"it is one of the last two writers", "att-x", func(rec *record, _ *attachment) {
			rec.Tracker.Writers = []subject.WriterState{{ID: "att-x", Epoch: 7}, {ID: "att-y", Epoch: 8}}
		}, true},
		{"its users are not deleted", "att-x", func(_ *record, a *attachment) { a.UsersLeft = true }, true},
		{"a dead client's lock is not broken", "att-x", func(_ *record, a *attachment) { a.DeadLocks = []lockOwner{{Locker: "client.1"}} }, true},
		{"it was cut off for its host's UNSURE", "att-x", func(_ *record, a *attachment) { a.Over = true }, true},
		{"it kept a user that is gone", "att-x", func(_ *record, a *attachment) { a.UserKept, a.Serial = true, 1 }, false},
		{"it kept a user that is there", kept, func(_ *record, a *attachment) { a.UserKept, a.Serial = true, 1 }, true},
		{"a block names it", blocked, func(*record, *attachment) {}, true},
		{"a block is for its address", "att-x", func(_ *record, a *attachment) { a.Binding.Address = of.Attachments[blocked].Binding.Address }, true},
		{"a block is for an earlier address", "att-x", func(_ *record, a *attachment) { a.Addresses = []netip.Addr{of.Attachments[blocked].Binding.Address} }, true},
	}
	check := func(t *testing.T, rt *Runtime, att string, change func(*record, *attachment), stays bool) {
		t.Helper()
		a := &attachment{Epoch: 7, Mode: subject.Active, Released: true, Binding: &binding{State: bindingRevoked, Address: free}}
		rec := &record{Phase: phaseReady, Attachments: map[string]*attachment{att: a}, Tracker: &subject.SubjectState{Version: 3, Active: 50, ReleasedIDs: []string{"att-other", att}}}
		change(rec, a)
		changed := rt.compact(rec, id)
		if there := rec.Attachments[att] != nil; there != stays || changed == stays || slices.Contains(rec.Tracker.ReleasedIDs, att) != stays || !slices.Contains(rec.Tracker.ReleasedIDs, "att-other") {
			t.Errorf("on record %v, want %v; changed %v, tombstones %v", there, stays, changed, rec.Tracker.ReleasedIDs)
		}
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if r.att == kept {
				// Its block goes, its user does not: only that keeps it.
				releaseRefs(t, rt, func(f *fenceRef) bool { return f.Holder == attachmentHolder(kept) })
			}
			check(t, rt, r.att, r.change, r.stays)
		})
	}
	if len(usersOf(t, kept)) != 1 {
		t.Fatal("the kept user went: its row shows nothing")
	}
	t.Run("the monitors do not answer", func(t *testing.T) {
		dead := newRuntime(t)
		dead.cluster.close()
		check(t, dead, "att-x", func(*record, *attachment) {}, true)
	})
}

// releaseRefs takes the obligations that match off the fence record, and nothing else.
func releaseRefs(t testing.TB, rt *Runtime, match func(*fenceRef) bool) {
	t.Helper()
	if err := rt.store.withObligations(t.Context(), func(tx *obligationTx) error {
		for key, e := range tx.o.Entries {
			maps.DeleteFunc(e.Refs, func(_ string, f *fenceRef) bool { return match(f) })
			if len(e.Refs) == 0 {
				delete(tx.o.Entries, key)
			}
		}
		return tx.save()
	}); err != nil {
		t.Fatal(err)
	}
}

// TestLateCallsOfADroppedAttachment: a late call is answered as if the attachment were
// still on record, and writes nothing.
func TestLateCallsOfADroppedAttachment(t *testing.T) {
	rt := newRuntimeWith(t, delegating(t))
	const fenced, stale = eristatus.ReasonFenced, eristatus.ReasonStaleEpoch
	type late struct {
		what   string
		call   func() (proto.Message, error)
		reason string // "" for OK
		code   codes.Code
		// is what an OK answers.
		is proto.Message
	}
	run := func(t *testing.T, id, att string, calls []late) {
		t.Helper()
		for _, c := range calls {
			before := rawRecord(t, rt, id)
			resp, err := c.call()
			if status.Code(err) != c.code || eristatus.Reason(err) != c.reason {
				t.Errorf("%s: %v %q (%v), want %v %q", c.what, status.Code(err), eristatus.Reason(err), err, c.code, c.reason)
			}
			if err == nil && !proto.Equal(resp, c.is) {
				t.Errorf("%s: %v, want %v", c.what, resp, c.is)
			}
			if !bytes.Equal(before, rawRecord(t, rt, id)) {
				t.Errorf("%s changed the record", c.what)
			}
		}
		if slices.Contains(attachmentsOf(t, rt, id), att) {
			t.Error("the attachment is on record again")
		}
	}
	calls := func(id string, pub *volumeruntimev1alpha1.PublishRequest, bound *volumeruntimev1alpha1.AuthorizeHostRequest, said []*corev1alpha1.SignedStatement, ref *corev1alpha1.DelegationRef, reason string, authorizeReason string, authorizeCode codes.Code) []late {
		att, epoch := pub.GetAttachmentId(), pub.GetEpoch()
		promote := promoteReq(att, id, epoch)
		promote.Delegation = ref
		promoteReason := reason
		if ref != nil {
			promoteReason = eristatus.ReasonModeConflict // A cell migrates nothing live.
		}
		out := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: id, Epoch: epoch, Delegation: ref}
		word := proto.CloneOf(out)
		word.Statements = said
		gone := &volumeruntimev1alpha1.UnpublishResponse{Fenced: reason == fenced}
		return []late{
			{"Publish", func() (proto.Message, error) { return rt.Publish(t.Context(), pub) }, reason, codes.FailedPrecondition, nil},
			{"AuthorizeHost", func() (proto.Message, error) { return rt.AuthorizeHost(t.Context(), bound) }, authorizeReason, authorizeCode, nil},
			{"AuthorizeHost of a newer binding", func() (proto.Message, error) { return rt.AuthorizeHost(t.Context(), rebound(bound)) }, authorizeReason, authorizeCode, nil},
			{"Promote", func() (proto.Message, error) { return rt.Promote(t.Context(), promote) }, promoteReason, codes.FailedPrecondition, nil},
			{"Unpublish", func() (proto.Message, error) { return rt.Unpublish(t.Context(), out) }, "", codes.OK, gone},
			{"Unpublish with the host's word", func() (proto.Message, error) { return rt.Unpublish(t.Context(), word) }, "", codes.OK, gone},
		}
	}
	for _, end := range []string{"released", "fenced"} {
		t.Run("central's, "+end, func(t *testing.T) {
			id := newReadyVolume(t, rt)
			releaseLater(t, rt, id)
			pub := publishReq(newAttachmentID(), id, 1, active)
			bound := bindReq(pub)
			if _, err := rt.Publish(t.Context(), pub); err != nil {
				t.Fatal(err)
			}
			authorize(t, rt, bound)
			said, err := letsGo(rt, pub.GetAttachmentId(), id)
			if err != nil {
				t.Fatal(err)
			}
			reason, up := stale, int64(0)
			if end == "fenced" {
				reason, up = fenced, 1
				fence(t, rt, id, "HostLost")
				releaseWhere(t, rt.cfg, func(o FenceObligation) bool { return o.Volume == id })
			}
			unpublishOK(t, rt, pub.GetAttachmentId(), id)
			for epoch := int64(2); epoch <= 5; epoch++ {
				unpublishOK(t, rt, nextEpoch(t, rt, id, epoch), id)
			}
			// Publish raises the active epoch above every one before.
			run(t, id, pub.GetAttachmentId(), calls(id, pub, bound, said, nil, reason, "", codes.NotFound))
			// A Fence up to an old epoch changes nothing for a holder.
			if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost"}); err != nil {
				t.Errorf("a late Fence: %v", err)
			}
			if rec, _ := recordOf(t, rt, id); rec.Attachments[pub.GetAttachmentId()] != nil || rec.Tracker.FencedUpTo != 1 {
				t.Errorf("after a late Fence: %v, fenced up to %d (before %d)", slices.Sorted(maps.Keys(rec.Attachments)), rec.Tracker.FencedUpTo, up)
			}
		})
		t.Run("a cell's, "+end, func(t *testing.T) {
			id, d := newDelegated(t, rt, "cell-"+randHex(4))
			bound := cellHolder(t, rt, id, d, 11, testHostAddr)
			pub := cellPublish(id, d, 11)
			att := pub.GetAttachmentId()
			said, err := letsGo(rt, att, id)
			if err != nil {
				t.Fatal(err)
			}
			reason := stale
			first := cellUnpublish(id, d, bound)
			if end == "fenced" {
				reason = fenced
				fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Reason: "HostLost", Delegation: refOf(d)}, "of the cell")
				releaseWhere(t, rt.cfg, func(o FenceObligation) bool { return o.Volume == id })
			} else {
				first.Statements = said
			}
			if _, err := rt.Unpublish(t.Context(), first); err != nil {
				t.Fatal(err)
			}
			for epoch := int64(12); epoch <= 15; epoch++ {
				held := cellHolder(t, rt, id, d, epoch, testHostAddr)
				out := cellUnpublish(id, d, held)
				if out.Statements, err = letsGo(rt, held.GetAttachmentId(), id); err != nil {
					t.Fatal(err)
				}
				if _, err := rt.Unpublish(t.Context(), out); err != nil {
					t.Fatal(err)
				}
			}
			run(t, id, att, calls(id, pub, bound, said, refOf(d), reason, reason, codes.FailedPrecondition))
			// Central's calls of the delegated volume.
			run(t, id, att, []late{{"central's Unpublish", func() (proto.Message, error) {
				return rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: id, Epoch: 11})
			}, eristatus.ReasonDelegatedToAnother, codes.FailedPrecondition, nil}})

			// The delegation ends, and the cell's calls come later still.
			if _, err := rt.Unpublish(t.Context(), baseRelease(id, d)); err != nil {
				t.Fatal(err)
			}
			unpublishOK(t, rt, nextEpoch(t, rt, id, d.GetUpToEpoch()+1), id)
			run(t, id, att, []late{
				{"the cell's Unpublish after the delegation", func() (proto.Message, error) { return rt.Unpublish(t.Context(), cellUnpublish(id, d, bound)) }, "", codes.OK, &volumeruntimev1alpha1.UnpublishResponse{Fenced: true}},
				{"the cell's Publish after the delegation", func() (proto.Message, error) { return rt.Publish(t.Context(), pub) }, eristatus.ReasonDelegationEnded, codes.FailedPrecondition, nil},
			})
		})
	}
}

// fabricate puts n ended attachments on volume id's record, at the epochs from 1 on,
// and raises the epoch above them. mod may change each.
func fabricate(t testing.TB, rt *Runtime, id string, n int, mod func(*attachment)) (size int) {
	t.Helper()
	changeRecord(t, rt, id, func(rec *record) {
		rec.Tracker = &subject.SubjectState{Version: 1, Active: int64(n), FencedUpTo: int64(n)}
		rec.Attachments = map[string]*attachment{}
		for e := range int64(n) {
			att := fmt.Sprintf("0b1c2d3e-0000-4000-8000-%012d", e)
			a := &attachment{Epoch: e + 1, Mode: subject.Active, Released: true, Serial: 1, Hosts: map[string]string{"cell-1/host-a": "host-a-uid-1"},
				Binding: &binding{Revision: 1, HostName: "host-a", HostUID: "host-a-uid-1", CellUID: "cell-1", InstanceUID: "instance-1", State: bindingRevoked, Address: netip.MustParseAddr("127.64.0.1")}}
			if mod != nil {
				mod(a)
			}
			rec.Attachments[att] = a
			rec.Tracker.ReleasedIDs = append(rec.Tracker.ReleasedIDs, att)
		}
	})
	return len(rawRecord(t, rt, id))
}

// TestAFullRecordShrinks: a record that Ceph takes no larger one of shrinks at its next
// Publish or Unpublish, and in steps where the monitors have to be asked.
func TestAFullRecordShrinks(t *testing.T) {
	rt := newRuntime(t)
	limit := func(mib string) {
		t.Helper()
		cmd, err := json.Marshal(map[string]string{"prefix": "config set", "who": "osd", "name": "osd_max_write_size", "value": mib})
		if err != nil {
			t.Fatal(err)
		}
		if _, info, err := cephtest.Shared(t).Admin(t).MonCommand(cmd); err != nil {
			t.Fatalf("osd_max_write_size: %v (%s)", err, info)
		}
	}
	defer limit("90")
	for _, first := range []string{"Publish", "Unpublish"} {
		t.Run(first, func(t *testing.T) {
			id := newReadyVolume(t, rt)
			limit("90")
			size := fabricate(t, rt, id, 14000, nil)
			if size < 5<<20 {
				t.Fatalf("the record has %d bytes: too small to show anything", size)
			}
			limit("4") // The least that Ceph takes.
			// It arrives at the OSD in its own time.
			full := func() bool {
				return rt.store.withLock(t.Context(), id, func(l *locked) error { return l.save(l.rec) }) != nil
			}
			for end := time.Now().Add(time.Minute); !full(); time.Sleep(50 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("the OSD still takes so large a record")
				}
			}
			if first == "Unpublish" {
				if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: newAttachmentID(), VolumeId: id, Epoch: 1}); err != nil {
					t.Fatal(err)
				}
			} else {
				nextEpochReleased(t, rt, id, 20000)
			}
			if now := len(rawRecord(t, rt, id)); now > 4096 {
				t.Fatalf("the record had %d bytes, and has %d", size, now)
			}
		})
	}
	t.Run("in steps", func(t *testing.T) {
		limit("90")
		id := newReadyVolume(t, rt)
		fabricate(t, rt, id, 2*compactQuestions+50, func(a *attachment) { a.UserKept = true })
		for i, want := range []int{compactQuestions + 50, 50, 0} {
			if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: newAttachmentID(), VolumeId: id, Epoch: 1}); err != nil {
				t.Fatal(err)
			}
			if got := len(attachmentsOf(t, rt, id)); got != want {
				t.Fatalf("after %d calls %d attachments are on record, want %d", i+1, got, want)
			}
		}
	})
}

func nextEpochReleased(t testing.TB, rt *Runtime, id string, epoch int64) {
	t.Helper()
	unpublishOK(t, rt, nextEpoch(t, rt, id, epoch), id)
}

// TestAnAddressIsDrawnAgain: the address of a dropped attachment may be another's of the
// volume. By then nothing of the first is left: no user, no block, and no client.
func TestAnAddressIsDrawnAgain(t *testing.T) {
	cfg := testConfig(t)
	cfg.ClientRange = netip.MustParsePrefix("127.99.9.0/30") // Three to draw.
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	type former struct {
		att, credential string
	}
	had := map[netip.Addr]former{}
	for epoch := int64(1); ; epoch++ {
		pub := publishReq(newAttachmentID(), id, epoch, active)
		if _, err := rt.Publish(t.Context(), pub); err != nil {
			t.Fatal(err)
		}
		credential := authorize(t, rt, bindReq(pub))
		ip := addressOf(t, credential)
		was, again := had[ip]
		if !again {
			if epoch > 4 {
				t.Fatalf("no address came again in %d epochs", epoch)
			}
			had[ip] = former{pub.GetAttachmentId(), credential}
			unpublishOK(t, rt, pub.GetAttachmentId(), id)
			continue
		}
		if slices.Contains(attachmentsOf(t, rt, id), was.att) {
			t.Fatal("the address of an attachment on record was drawn")
		}
		if blockedNow(t, ip) || len(usersOf(t, was.att)) != 0 {
			t.Fatalf("the address %s is blocked (%v), or the first one's users %v are left", ip, blockedNow(t, ip), usersOf(t, was.att))
		}
		if credentialWorks(t, rt, was.att, []byte(was.credential)) {
			t.Fatal("the credential of the first still works")
		}
		w := writerAs(t, credential, id)
		if err := w.write(); err != nil {
			t.Fatalf("the second with the address cannot write: %v", err)
		}
		// A Fence of the second is not taken for the first's.
		fenceUpTo(t, rt, id, epoch)
		if o := obligationOf(t, rt, id, attachmentHolder(pub.GetAttachmentId())); o.Entry != clientKey(ip) {
			t.Fatalf("the Fence blocked %s, want %s", o.Entry, clientKey(ip))
		}
		if err := w.write(); err == nil {
			t.Fatal("the second writes after its Fence")
		}
		unpublishOK(t, rt, pub.GetAttachmentId(), id)
		return
	}
}

// TestADeletionGoesOn: a DeleteVolume whose time is over stops after the user that it
// is at, and the next one goes on. It finds every user on the volume, also one of an
// attachment that the record has dropped.
func TestADeletionGoesOn(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	var atts []string
	for epoch := int64(1); epoch <= 3; epoch++ {
		att := nextEpoch(t, rt, id, epoch)
		fenceUpTo(t, rt, id, epoch)
		unpublishOK(t, rt, att, id)
		atts = append(atts, att)
	}
	image := ""
	if err := rt.store.withLock(t.Context(), id, func(l *locked) (err error) {
		image, err = imageID(l.ioctx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// A call that died made this one after all: nobody has its key.
	dropped := newAttachmentID()
	mon, osd := rbdconn.Caps(rt.cfg.Pool, id, ImageName, image, rbdconn.Scope{Client: netip.MustParseAddr("127.64.0.9"), Networks: []string{"127.0.0.1/32"}}, false)
	if _, err := rt.cluster.mon(map[string]any{"prefix": "auth get-or-create", "entity": "client." + rbdconn.User(dropped, 1), "caps": []string{"mon", mon, "osd", osd}, "format": "json"}); err != nil {
		t.Fatal(err)
	}
	atts = append(atts, dropped)
	left := func() (n int) {
		for _, att := range atts {
			n += len(usersOf(t, att))
		}
		return n
	}
	if left() != 4 {
		t.Fatalf("%d users are there, want 4", left())
	}
	for want := 3; want >= 0; want-- {
		ctx, cancel := context.WithCancel(t.Context())
		reset := faults.Set("rbdruntime.delete.user", func() error { cancel(); return nil })
		_, err := rt.DeleteVolume(ctx, &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
		reset()
		cancel()
		if left() != want {
			t.Fatalf("%d users are left, want %d (%v)", left(), want, err)
		}
		if want > 0 && status.Code(err) != codes.Unavailable {
			t.Fatalf("DeleteVolume with %d users left: %v, want Unavailable", want, err)
		}
	}
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatal(err)
	}
}
