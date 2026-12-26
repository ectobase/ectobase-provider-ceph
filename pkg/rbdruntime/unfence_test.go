// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"testing"

	"google.golang.org/grpc/codes"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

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
