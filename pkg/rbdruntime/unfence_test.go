// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// TestAnObligationNamesItsFence: each obligation has the epoch and the assignment of the
// Fence that made it. That of central has no assignment, also if it cuts off a cell's
// holder.
func TestAnObligationNamesItsFence(t *testing.T) {
	rt := newRuntime(t)
	id, d := newDelegated(t, rt, "cell-"+randHex(4))
	first := cellHolder(t, rt, id, d, 11, testHostAddr)
	fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Reason: "HostLost", Delegation: refOf(d)}, "of the cell")
	second := cellHolder(t, rt, id, d, 12, testHostAddr)
	fenceOK(t, rt, wholeRange(&volumeruntimev1alpha1.FenceRequest{VolumeId: id, Reason: "CellLost"}, d), "of central")
	for att, want := range map[string]FenceObligation{
		first.GetAttachmentId():  {UpTo: 11, Assignment: d.GetAssignmentUid()},
		second.GetAttachmentId(): {UpTo: d.GetUpToEpoch()},
	} {
		if o := obligationOf(t, rt, id, attachmentHolder(att)); o.UpTo != want.UpTo || o.Assignment != want.Assignment {
			t.Errorf("the obligation of %s is of the Fence up to %d of assignment %q, want %d and %q", att, o.UpTo, o.Assignment, want.UpTo, want.Assignment)
		}
	}
}

// TestAFenceThatLostTheLockBlocksNobody: another call had the volume's lock since the Fence
// read the record, and may have ended that very Fence. The Fence records no obligation, and
// is not refused: repeated, it cuts the holder off.
func TestAFenceThatLostTheLockBlocksNobody(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	address := addressOf(t, authorize(t, rt, f.req))
	reset := faults.Set("rbdruntime.cut.read", func() error {
		breakVolumeLock(t, rt, f.vol)
		return other.store.withLock(t.Context(), f.vol, func(*locked) error { return nil })
	})
	_, err := rt.Fence(t.Context(), fenceReq(f.vol, 11, "HostLost"))
	reset()
	expectCode(t, err, codes.Unavailable, "the Fence that lost the volume's lock")
	if obs := obligationsOf(t, rt, f.vol); len(obs) != 0 || blockedNow(t, address) {
		t.Fatalf("the Fence that lost the volume's lock left %+v, blocked: %v", obs, blockedNow(t, address))
	}
	fence(t, rt, f.vol, "HostLost")
	if !blockedNow(t, address) {
		t.Fatal("the Fence repeated cut nobody off")
	}
}

// unfenceReq is the cell's Unfence of its Fence of volume id up to an epoch.
func unfenceReq(id string, upTo int64) *volumeruntimev1alpha1.UnfenceRequest {
	return &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id, UpToEpoch: upTo, Delegation: refOf(delegationOf(id))}
}

// unfenceRangeReq is central's Unfence of all of d.
func unfenceRangeReq(id string, d *corev1alpha1.Delegation) *volumeruntimev1alpha1.UnfenceRequest {
	return &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id, UpToEpoch: d.GetUpToEpoch(), EndsDelegation: endedOf(d)}
}

func unfence(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.UnfenceRequest) *volumeruntimev1alpha1.UnfenceResponse {
	t.Helper()
	resp, err := rt.Unfence(t.Context(), req)
	if err != nil {
		t.Fatalf("Unfence up to %d: %v", req.GetUpToEpoch(), err)
	}
	if lifted := resp.GetBlock() == blockLifted; lifted != (resp.GetMessage() == "") {
		t.Fatalf("Unfence up to %d: %v with message %q", req.GetUpToEpoch(), resp.GetBlock(), resp.GetMessage())
	}
	return resp
}

// expectLeft checks what Unfence says is left, and returns its message.
func expectLeft(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.UnfenceRequest, want volumeruntimev1alpha1.FenceBlock, when string) string {
	t.Helper()
	resp := unfence(t, rt, req)
	if resp.GetBlock() != want {
		t.Fatalf("%s: %v (%s), want %v", when, resp.GetBlock(), resp.GetMessage(), want)
	}
	return resp.GetMessage()
}

// releaseAsTold releases what the message of an Unfence names, as its command has it.
func releaseAsTold(t testing.TB, rt *Runtime, message string, evidence Evidence) error {
	t.Helper()
	rel := FenceRelease{Evidence: evidence, Note: "checked by the test"}
	for _, word := range strings.Fields(message) {
		if id, ok := strings.CutPrefix(word, "--obligation="); ok {
			rel.Obligations = append(rel.Obligations, id)
		}
		if seq, ok := strings.CutPrefix(word, "--as-of="); ok {
			var err error
			if rel.AsOf, err = strconv.ParseUint(seq, 10, 64); err != nil {
				t.Fatal(err)
			}
		}
	}
	if len(rel.Obligations) == 0 || !strings.Contains(message, "--ceph-pool="+rt.cfg.Pool+" ") {
		t.Fatalf("no command in %q", message)
	}
	_, err := rt.ReleaseFence(t.Context(), rel)
	return err
}

// TestUnfenceSaysWhatIsLeft: nothing is in effect before the Fence. After it the block
// ends by itself, whatever the host is said to have let go of, and is LIFTED only once it
// is gone. A Fence that comes again then blocks nobody.
func TestUnfenceSaysWhatIsLeft(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	w := writerAs(t, authorize(t, rt, f.req), f.vol)
	asks := unfenceReq(f.vol, 11)
	letGo := unfenceReq(f.vol, 11)
	letGo.HostLetGo = true
	for _, req := range []*volumeruntimev1alpha1.UnfenceRequest{asks, letGo} {
		expectLeft(t, rt, req, blockStands, "before the Fence")
	}
	if err := w.write(); err != nil {
		t.Fatalf("the holder after an Unfence of a Fence that never came: %v", err)
	}

	fence(t, rt, f.vol, "HostLost")
	o := obligationOf(t, rt, f.vol, attachmentHolder(f.att))
	for _, req := range []*volumeruntimev1alpha1.UnfenceRequest{asks, letGo, asks} {
		if m := expectLeft(t, rt, req, blockEndsByItself, "after the Fence"); !strings.Contains(m, o.ID) {
			t.Errorf("the message %q does not name obligation %s", m, o.ID)
		}
		expectBlocked(t, rt, o.Entry, true, "after an Unfence")
	}
	w.expectCutOff(t, "Unfence")
	endBlocks(t, rt)
	c.turn(4)
	endBlocks(t, rt)
	expectBlocked(t, rt, o.Entry, false, "the secrets turned over")
	expectLeft(t, rt, asks, blockLifted, "once the block is gone")
	fence(t, rt, f.vol, "HostLost")
	expectBlocked(t, rt, o.Entry, false, "a Fence that comes again")
	expectLeft(t, rt, asks, blockLifted, "after a Fence that came again")
}

// TestUnfenceIsAboutItsOwnFence: a cell's is about its own Fence, central's about its own
// and those of the cell in the range that it ends. A later range of the same assignment
// has Fences of its own.
func TestUnfenceIsAboutItsOwnFence(t *testing.T) {
	rt := newRuntime(t)
	script(rt)
	id, d := newDelegated(t, rt, "cell-"+randHex(4))
	cellHolder(t, rt, id, d, 11, testHostAddr)
	cellFence := func(d *corev1alpha1.Delegation, upTo int64) {
		t.Helper()
		fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: "HostLost", Delegation: refOf(d)}, "of the cell")
	}
	cellFence(d, 11)
	cellHolder(t, rt, id, d, 12, testHostAddr)
	cellFence(d, 12)
	fenceOK(t, rt, wholeRange(&volumeruntimev1alpha1.FenceRequest{VolumeId: id, Reason: "CellLost"}, d), "of central")
	own := func(d *corev1alpha1.Delegation, upTo int64) *volumeruntimev1alpha1.UnfenceRequest {
		return &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id, UpToEpoch: upTo, Delegation: refOf(d)}
	}
	central := &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id, UpToEpoch: d.GetUpToEpoch()}
	expectLeft(t, rt, own(d, 11), blockEndsByItself, "of the first Fence")
	expectLeft(t, rt, own(d, 12), blockEndsByItself, "of the second Fence")
	expectLeft(t, rt, own(newDelegation("cell-x"), 11), blockLifted, "of another cell")
	expectLeft(t, rt, central, blockLifted, "of central's Fence, which found nobody")
	expectLeft(t, rt, unfenceRangeReq(id, d), blockEndsByItself, "of the whole range")

	releaseRefs(t, rt, func(f *fenceRef) bool { return f.Volume == id && f.UpTo == 11 })
	expectLeft(t, rt, own(d, 11), blockLifted, "of the first Fence, whose block is gone")
	expectLeft(t, rt, own(d, 12), blockEndsByItself, "of the second Fence alone")
	releaseRefs(t, rt, func(f *fenceRef) bool { return f.Volume == id })

	again := proto.CloneOf(d)
	again.BaseAttachmentId, again.BaseEpoch, again.UpToEpoch = "base-"+randHex(6), d.GetUpToEpoch()+1, 2000
	delegateAs(t, rt, id, again)
	cellHolder(t, rt, id, again, 1002, testHostAddr)
	cellFence(again, 1002)
	expectLeft(t, rt, unfenceRangeReq(id, d), blockLifted, "of the first range")
	expectLeft(t, rt, own(again, 1002), blockEndsByItself, "of the next range")
}

// TestABlockThatNeverEndsByItselfStands: with the switch off, or a Ceph too old, a storage
// operator releases it, by the command that the answer names.
func TestABlockThatNeverEndsByItselfStands(t *testing.T) {
	for what, set := range map[string]func(*Runtime, *scriptedCeph){
		"--end-fence-blocks=false": func(rt *Runtime, _ *scriptedCeph) { rt.cfg.KeepFenceBlocks = true },
		"older than 20.2.4":        func(_ *Runtime, c *scriptedCeph) { c.err = errNoTicketState },
	} {
		t.Run(what, func(t *testing.T) {
			rt := newRuntime(t)
			set(rt, script(rt))
			f, key := fencedFixture(t, rt)
			letGo := unfenceReq(f.vol, 11)
			letGo.HostLetGo = true
			message := expectLeft(t, rt, letGo, blockStands, "with "+what)
			if !strings.Contains(message, what) {
				t.Errorf("the message %q does not say why", message)
			}
			if err := releaseAsTold(t, rt, message, EvidenceRebooted); err != nil {
				t.Fatalf("the command of %q: %v", message, err)
			}
			if e := recorded(t, rt, key); e != nil {
				t.Fatalf("on record after the release: %+v", e)
			}
			expectLeft(t, rt, letGo, blockLifted, "after the release")
		})
	}
	// An error that says nothing about Ceph's age is no reason to call an operator.
	rt := newRuntime(t)
	script(rt).err = errors.New("timed out")
	f, _ := fencedFixture(t, rt)
	expectLeft(t, rt, unfenceReq(f.vol, 11), blockEndsByItself, "while Ceph does not answer")
}

// TestUnfenceAfterALostRecord: while the cluster's fence record is lost nobody knows what
// is left, not even of a volume that is gone. Made anew, it has the block without its
// Fence: that stands until a storage operator releases it, also once the host gave its word,
// and if the Fence is ended by force. The storage operator can force too.
func TestUnfenceAfterALostRecord(t *testing.T) {
	c, err := cephtest.StartWith(t.Context(), cephtest.Options{Mons: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	cfg := testConfig(t)
	cfg.ConfPath, cfg.KeyringPath, cfg.Pool = c.ConfPath, c.KeyringPath, c.Pool
	rt := newRuntimeWith(t, cfg)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	delegateAs(t, rt, id, delegationOf(id))
	pub := publishReq(id, 11, active)
	if _, err := rt.Publish(t.Context(), pub); err != nil {
		t.Fatal(err)
	}
	address := addressOf(t, authorize(t, rt, bindReq(pub)))
	fence(t, rt, id, "HostLost")

	h, err := rt.cluster.fenceHome()
	if err != nil {
		t.Fatal(err)
	}
	io, err := rt.cluster.homeIOCtx(h)
	if err != nil {
		t.Fatal(err)
	}
	defer io.Destroy()
	if err := io.Delete(h.oid); err != nil {
		t.Fatal(err)
	}
	for what, vol := range map[string]string{"the volume": id, "a volume that is gone": newVolumeID(t)} {
		if resp, err := rt.Unfence(t.Context(), unfenceReq(vol, 11)); err == nil {
			t.Fatalf("Unfence of %s while the record is lost: %v", what, resp)
		}
	}
	got, err := rt.ReestablishRecord(t.Context(), "deleted by the test")
	if err != nil {
		t.Fatal(err)
	}
	acknowledge(t, rt, got.Incident.ID)
	resolveVolume(t, rt, got.Incident.ID, id)

	expectLeft(t, rt, unfenceReq(id, 11), blockStands, "of a block without its Fence")
	for range 2 {
		expectLeft(t, rt, forcedReq(id, 11), blockStands, "of a block without its Fence, by force")
	}
	if o, err := rt.readFenceRecord(); err != nil || !o.blocks(address) {
		t.Fatalf("after a forced Unfence of a block without its Fence: %+v, %v", o, err)
	}
	signed, err := letsGo(rt, pub.GetAttachmentId(), id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Unpublish(t.Context(), unpublishReq(id, 11, signed)); err != nil {
		t.Fatal(err)
	}
	letGo := unfenceReq(id, 11)
	letGo.HostLetGo = true
	message := expectLeft(t, rt, letGo, blockStands, "of a block without its Fence, after the host's word")
	if err := releaseAsTold(t, rt, message, EvidenceForced); err != nil {
		t.Fatalf("the command of %q: %v", message, err)
	}
	if o, err := rt.readFenceRecord(); err != nil || o.blocks(address) {
		t.Fatalf("after the release: %+v, %v", o, err)
	}
	if forced, err := rt.ForcedReleases(); err != nil || len(forced) != 1 {
		t.Fatalf("the forced releases on record: %+v, %v; want one", forced, err)
	}
	expectLeft(t, rt, letGo, blockLifted, "after the release")
}

func forcedReq(id string, upTo int64) *volumeruntimev1alpha1.UnfenceRequest {
	req := unfenceReq(id, upTo)
	req.Forced = true
	return req
}

// expectNextHolder checks that epoch 11 of volume id is over, and that the next holder
// takes the image's lock and writes.
func expectNextHolder(t *testing.T, rt *Runtime, id string) {
	t.Helper()
	_, err := rt.Publish(t.Context(), publishReq(id, 11, active))
	expectReason(t, err, eristatus.ReasonFenced, "a Publish at the ended epoch")
	pub := publishReq(id, 12, active)
	if _, err := publish(t, rt, pub); err != nil {
		t.Fatalf("the next holder: %v", err)
	}
	lockerWriter(t, authorize(t, rt, bindReq(pub)), id)
}

// TestAForcedUnfenceTakesTheBlockAway: also with the switch off. The users go, the record
// says that it was forced, and a late Fence blocks nobody. The blocks of other Fences stay.
func TestAForcedUnfenceTakesTheBlockAway(t *testing.T) {
	rt := newRuntime(t)
	script(rt)
	rt.cfg.KeepFenceBlocks = true
	f, key := fencedFixture(t, rt)
	_, other := fencedFixture(t, rt)
	id := obligationOf(t, rt, f.vol, attachmentHolder(f.att)).ID
	for range 2 {
		expectLeft(t, rt, forcedReq(f.vol, 11), blockLifted, "by force")
		expectBlocked(t, rt, key, false, "by force")
	}
	expectBlocked(t, rt, other, true, "another volume's Fence was ended")
	if us := usersOf(t, f.att); len(us) != 0 {
		t.Errorf("the users %v are left", us)
	}
	forced, err := rt.ForcedReleases()
	if err != nil {
		t.Fatal(err)
	}
	if n := len(slices.DeleteFunc(forced, func(r ForcedRelease) bool { return !slices.Contains(r.Obligations, id) })); n != 1 {
		t.Errorf("%d forced releases of %s are on record, want 1", n, id)
	}
	fence(t, rt, f.vol, "HostLost")
	expectBlocked(t, rt, key, false, "a Fence that comes late")
	expectNextHolder(t, rt, f.vol)
	fenceOK(t, rt, fenceReq(f.vol, 12, "HostLost"), "of the next epoch")
	expectBlocked(t, rt, obligationOf(t, rt, f.vol, attachmentHolder(attachmentOf(f.vol, 12))).Entry, true, "the next epoch's Fence")
}

// TestAForcedUnfenceBeforeTheFence: the epoch is over and nobody is blocked, not by the
// broken lock either. The old client writes on, which is the danger of it, and the next
// holder is served all the same.
func TestAForcedUnfenceBeforeTheFence(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	credential := authorize(t, rt, f.req)
	lockerWriter(t, credential, f.vol)
	w := writerAs(t, credential, f.vol)
	expectLeft(t, rt, forcedReq(f.vol, 11), blockLifted, "by force, before the Fence")
	if us := usersOf(t, f.att); len(us) != 0 {
		t.Errorf("the users %v are left", us)
	}
	expectNextHolder(t, rt, f.vol)
	fence(t, rt, f.vol, "HostLost")
	expectLeft(t, rt, unfenceReq(f.vol, 11), blockLifted, "after a late Fence")
	// Whatever its nonce, and for however long: a client that takes the lock would block so.
	listed := slices.ContainsFunc(blocklistOf(t), func(e string) bool {
		ip, err := addrIP(e)
		return err == nil && ip == addressOf(t, credential)
	})
	if obs := obligationsOf(t, rt, f.vol); len(obs) != 0 || listed {
		t.Errorf("the old client is blocked: %v, obligations %+v", listed, obs)
	}
	if err := w.write(); err != nil {
		t.Errorf("the old client's write: %v, want that nothing stops it", err)
	}
}

// TestAForcedUnfenceThatDies: wherever it dies, before the Fence, after it, and after one
// that died itself. Until it is on record the block stands; from then on a late Fence sets
// none. Another process finishes it.
func TestAForcedUnfenceThatDies(t *testing.T) {
	points := []string{"rbdruntime.cut.revoked", "rbdruntime.release.deleted", "rbdruntime.unfence.revoked", "rbdruntime.unfence.recorded",
		"rbdruntime.unfence.released", "rbdruntime.entries.removing", "rbdruntime.entries.removed"}
	reached := map[string]bool{}
	for start, dies := range map[string]string{"before the Fence": "rbdruntime.cut.read", "after a Fence that died": "rbdruntime.cut.revoked", "after the Fence": ""} {
		for _, point := range points {
			t.Run(start+"/"+point, func(t *testing.T) {
				rt, other := newRuntime(t), newRuntime(t)
				f := newBoundFixture(t, rt)
				releaseLater(t, rt, f.vol)
				key := clientKey(addressOf(t, authorize(t, rt, f.req)))
				reset := func() {}
				if dies != "" {
					reset = faults.Set(dies, func() error { return errors.New("died") })
				}
				_, err := rt.Fence(t.Context(), fenceReq(f.vol, 11, "HostLost"))
				reset()
				if (err != nil) != (dies != "") {
					t.Fatalf("the Fence: %v", err)
				}
				blocked := isListed(t, rt, key)
				if blocked != (start != "before the Fence") {
					t.Fatalf("blocked %s: %v", start, blocked)
				}

				hit := false
				reset = faults.Set(point, func() error { hit = true; return errors.New("died") })
				resp, err := rt.Unfence(t.Context(), forcedReq(f.vol, 11))
				reset()
				if hit != (err != nil) {
					t.Fatalf("the Unfence that died (%v): %v, %v", hit, resp, err)
				}
				if hit {
					reached[point] = true
					rec, _ := recordOf(t, rt, f.vol)
					if rec.Tracker.LiftedUpTo < 11 && isListed(t, rt, key) != blocked {
						t.Fatal("the block went before the volume's record had it")
					}
					if rec.Tracker.LiftedUpTo >= 11 {
						fence(t, other, f.vol, "HostLost")
						if !blocked && isListed(t, rt, key) {
							t.Fatal("a late Fence set a block")
						}
					}
				}
				expectLeft(t, other, forcedReq(f.vol, 11), blockLifted, "repeated")
				expectBlocked(t, rt, key, false, "repeated")
				if us := usersOf(t, f.att); len(us) != 0 {
					t.Errorf("the users %v are left", us)
				}
				expectNextHolder(t, other, f.vol)
			})
		}
	}
	for _, point := range points {
		if !reached[point] {
			t.Errorf("no Unfence died at %s", point)
		}
	}
}

// TestACellWithoutTheVolumeForcesItsOwnFenceOnly: its block goes. The next cell's holder,
// and the epochs, are none of its business.
func TestACellWithoutTheVolumeForcesItsOwnFenceOnly(t *testing.T) {
	rt := newRuntime(t)
	id, d := newDelegated(t, rt, "cell-"+randHex(4))
	held := cellHolder(t, rt, id, d, 11, testHostAddr)
	fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Reason: "HostLost", Delegation: refOf(d)}, "of the cell")
	key := obligationOf(t, rt, id, attachmentHolder(held.GetAttachmentId())).Entry
	fenceOK(t, rt, wholeRange(&volumeruntimev1alpha1.FenceRequest{VolumeId: id, Reason: "CellLost"}, d), "of central")
	next := newDelegation("cell-" + randHex(4))
	next.BaseEpoch, next.UpToEpoch = d.GetUpToEpoch()+1, 2000
	delegateAs(t, rt, id, next)
	runs := cellHolder(t, rt, id, next, 1002, testHostAddr)

	expectLeft(t, rt, &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id, UpToEpoch: 1002, Delegation: refOf(d), Forced: true}, blockLifted, "beyond the cell's range")
	expectBlocked(t, rt, key, true, "another epoch was named")
	expectLeft(t, rt, &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id, UpToEpoch: 11, Delegation: refOf(d), Forced: true}, blockLifted, "of the cell's own Fence")
	expectBlocked(t, rt, key, false, "the cell forced its own")
	if len(usersOf(t, runs.GetAttachmentId())) != 1 {
		t.Error("the next cell's holder lost its user")
	}
	authorize(t, rt, runs)
}
