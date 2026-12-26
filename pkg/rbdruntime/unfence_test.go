// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"testing"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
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
