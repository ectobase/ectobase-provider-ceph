// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// TestFenceObligationLimit: a cell at its limit gets no new authority; what it has
// goes on, whatever takes authority away works, and another cell notices nothing. The
// Fences that brought it there free it once they are repeated: a block in effect does
// not count.
func TestFenceObligationLimit(t *testing.T) {
	cfg := testConfig(t)
	cfg.FenceObligationLimit = 2
	rt := newRuntimeWith(t, cfg)
	cell, other := "cell-"+randHex(4), "cell-"+randHex(4)
	full, fullD := newDelegated(t, rt, cell)
	second, secondD := newDelegated(t, rt, cell)
	idle, idleD := newDelegated(t, rt, cell)
	running, runningD := newDelegated(t, rt, cell)
	held := cellHolder(t, rt, running, runningD, 11, testHostAddr)
	img := lockerWriter(t, authorize(t, rt, held), running)
	fresh := newReadyVolume(t, rt)

	cellFence := func(id string, d *corev1alpha1.Delegation, upTo int64) error {
		_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: "HostLost", Delegation: refOf(d)})
		return err
	}
	refused := func(err error, what string) {
		t.Helper()
		expectReason(t, err, eristatus.ReasonProviderNotReady, what)
		if !strings.Contains(err.Error(), "its limit is 2") {
			t.Fatalf("%s: %v; want it to name the limit", what, err)
		}
	}
	unfinished := func(id string, d *corev1alpha1.Delegation) {
		t.Helper()
		cellHolder(t, rt, id, d, 11, lostAddr())
		reset := faults.Set("rbdruntime.entries.recorded", func() error { return errors.New("the monitors do not answer") })
		defer reset()
		if err := cellFence(id, d, 11); err == nil {
			t.Fatal("a Fence passed its fault")
		}
	}
	unfinished(full, fullD)
	unfinished(second, secondD)

	// At the limit.
	_, err := rt.Publish(t.Context(), cellPublish(idle, idleD, 11))
	refused(err, "a new Publish of the cell")
	_, err = rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: fresh, Delegation: newDelegation(cell)})
	refused(err, "a Delegate for the cell")
	_, err = rt.AuthorizeHost(t.Context(), rebound(held))
	refused(err, "a newer binding of a credential in use")

	// What it has goes on, a repeat too.
	if _, err := rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: full, Delegation: fullD}); err != nil {
		t.Errorf("the Delegate repeated: %v", err)
	}
	if _, err := rt.Publish(t.Context(), cellPublish(running, runningD, 11)); err != nil {
		t.Errorf("the Publish repeated: %v", err)
	}
	authorize(t, rt, held)
	if err := tryWrite(img, 5); err != nil {
		t.Errorf("the running writer's write: %v", err)
	}

	assess := func(cell string) *corev1alpha1.HostReadiness {
		t.Helper()
		resp, err := rt.AssessHosts(t.Context(), &volumeruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: []*corev1alpha1.HostTarget{{Host: testHost(), Addresses: []string{testHostAddr}}}})
		if err != nil {
			t.Fatal(err)
		}
		return resp.GetHosts()[0]
	}
	if h := assess(cell); h.GetReady() || h.GetReadyReason() != ReasonFenceObligationLimit || !strings.Contains(h.GetMessage(), "its limit is 2") {
		t.Errorf("the host of the cell at the limit: %v", h)
	}
	// Blocks are the cluster's, and other tests leave some.
	if h := assess(other); !h.GetReady() || strings.Contains(h.GetMessage(), "outstanding") {
		t.Errorf("the host of another cell: %v", h)
	}
	if h := assess(""); !h.GetReady() || !strings.Contains(h.GetMessage(), "outstanding") {
		t.Errorf("central's assessment does not name the outstanding obligations: %v", h)
	}

	// Another cell.
	id, d := newDelegated(t, rt, other)
	cellHolder(t, rt, id, d, 11, lostAddr())
	if err := cellFence(id, d, 11); err != nil {
		t.Errorf("another cell's Fence: %v", err)
	}

	// Whatever takes authority away.
	release := cellUnpublish(running, runningD, held)
	if release.Statements, err = letsGo(rt, held.GetAttachmentId(), running); err != nil {
		t.Fatal(err)
	}
	_ = img.Close()
	if _, err := rt.Unpublish(t.Context(), release); err != nil {
		t.Errorf("the cell's Unpublish: %v", err)
	}
	if n := len(obligationsOf(t, rt, running)); n != 0 {
		t.Errorf("the Unpublish on the host's word left %d obligations", n)
	}
	if _, err := rt.Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: full}); err != nil {
		t.Errorf("central's Unfence: %v", err)
	}
	if _, err := rt.Unpublish(t.Context(), baseRelease(running, runningD)); err != nil {
		t.Errorf("the release of a base grant: %v", err)
	}
	if err := cellFence(full, fullD, 11); err != nil {
		t.Errorf("the cell's Fence repeated at the limit: %v", err)
	}
	if err := cellFence(second, secondD, 11); err != nil {
		t.Errorf("the other Fence repeated: %v", err)
	}
	if h := assess(cell); !h.GetReady() {
		t.Errorf("the host of the cell, all of whose Fences are done: %v", h)
	}
	if _, err := rt.Publish(t.Context(), cellPublish(idle, idleD, 11)); err != nil {
		t.Errorf("a new Publish of the cell, all of whose Fences are done: %v", err)
	}
}

// TestObligationsCountForTheHoldersCell: also one that central's Fence of an
// undelegated Machine leaves, until its block is in effect.
func TestObligationsCountForTheHoldersCell(t *testing.T) {
	rt := newRuntime(t)
	id, cell := newReadyVolume(t, rt), "cell-"+randHex(4)
	releaseLater(t, rt, id)
	pub := publishReq(newAttachmentID(), id, 1, active)
	t.Cleanup(func() { _ = unpublish(rt, pub.GetAttachmentId(), id) })
	if _, err := rt.Publish(t.Context(), pub); err != nil {
		t.Fatal(err)
	}
	bound := bindReq(pub)
	bound.CellUid = cell
	lockerWriter(t, authorize(t, rt, bound), id)
	counts := func(when string, want int) (blocks int) {
		t.Helper()
		fi, err := rt.FenceIntegrity(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if n := fi.Obligations[cell]; n != want {
			t.Fatalf("%d obligations count for the cell %s, want %d: %v", n, when, want, obligationsOf(t, rt, id))
		}
		return fi.ClientBlocks
	}
	before := counts("at first", 0)
	reset := faults.Set("rbdruntime.entries.recorded", func() error { return errors.New("the monitors do not answer") })
	_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost"})
	reset()
	if err == nil {
		t.Fatal("the Fence passed its fault")
	}
	if n := counts("with its entry on record only", 1); n != before {
		t.Fatalf("%d entries stand in effect, was %d", n, before)
	}
	fence(t, rt, id, "HostLost")
	if n := counts("with its entry in effect", 0); n != before+1 {
		t.Fatalf("%d entries stand in effect, want one more than %d", n, before)
	}
}
