// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"slices"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// TestFenceObligationLimit: a cell at its limit gets no new authority and adds
// no obligation itself; what it has goes on, whatever takes authority away
// works, and another cell notices nothing.
func TestFenceObligationLimit(t *testing.T) {
	cfg := delegating(t)
	cfg.FenceObligationLimit = 2
	rt := newRuntimeWith(t, cfg)
	cell, other := "cell-"+randHex(4), "cell-"+randHex(4)
	full, fullD := newDelegated(t, rt, cell)
	running, runningD := newDelegated(t, rt, cell)
	held := cellHolder(t, rt, running, runningD, 11, testHostAddr)
	img := lockerWriter(t, authorize(t, rt, held), running)
	fresh := newReadyVolume(t, rt)

	cellFence := func(id string, d *corev1alpha1.Delegation, upTo int64, addrs ...string) error {
		_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: "HostLost", Delegation: refOf(d), HostAddresses: addrs})
		return err
	}
	refused := func(err error, what string) {
		t.Helper()
		expectReason(t, err, eristatus.ReasonProviderNotReady, what)
		if !strings.Contains(err.Error(), "its limit is 2") {
			t.Fatalf("%s: %v; want it to name the limit", what, err)
		}
	}
	hosts := []string{lostAddr(), lostAddr(), lostAddr()}

	refused(cellFence(full, fullD, 11, hosts...), "a Fence whose addresses pass the limit")
	if n := len(obligationsOf(t, rt, full)); n != 0 {
		t.Fatalf("the refused Fence left %d obligations", n)
	}
	for range 2 { // The second is the same call, at the limit.
		if err := cellFence(full, fullD, 11, hosts[:2]...); err != nil {
			t.Fatalf("the Fence that reaches the limit: %v", err)
		}
	}
	refused(cellFence(full, fullD, 11, hosts...), "the same Fence with one more address")
	if slices.Contains(blocklistedRanges(t), hosts[2]+":0/32") {
		t.Fatal("a refused Fence blocklisted an address")
	}

	// At the limit.
	_, err := rt.Publish(t.Context(), cellPublish(full, fullD, 12))
	refused(err, "a new Publish of the cell")
	_, err = rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: fresh, Delegation: newDelegation(cell)})
	refused(err, "a Delegate for the cell")
	refused(cellFence(running, runningD, 11), "the cell's Fence of another volume")
	next := rebound(held)
	_, err = rt.AuthorizeHost(t.Context(), next)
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
	if h := assess(other); !h.GetReady() || h.GetMessage() != "" {
		t.Errorf("the host of another cell: %v", h)
	}
	if h := assess(""); !h.GetReady() || !strings.Contains(h.GetMessage(), "outstanding") {
		t.Errorf("central's assessment does not name the outstanding obligations: %v", h)
	}

	// Another cell.
	id, d := newDelegated(t, rt, other)
	cellHolder(t, rt, id, d, 11, lostAddr())
	if err := cellFence(id, d, 11, lostAddr()); err != nil {
		t.Errorf("another cell's Fence: %v", err)
	}

	// Whatever takes authority away, past the limit.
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
	if _, err := rt.Fence(t.Context(), wholeRange(lostHost(full, 0, hosts[2]), fullD)); err != nil {
		t.Errorf("central's Fence: %v", err)
	}
	if !slices.Contains(blocklistedRanges(t), hosts[2]+":0/32") {
		t.Error("central's Fence at the limit blocklisted nothing")
	}
	if _, err := rt.Unpublish(t.Context(), baseRelease(running, runningD)); err != nil {
		t.Errorf("the release of a base grant: %v", err)
	}
}

// TestObligationsCountForTheHoldersCell: also those that central's Fence and an
// undelegated Machine leave.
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
	fence(t, rt, id, "HostLost", lostAddr())
	fi, err := rt.FenceIntegrity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if n := fi.Obligations[cell]; n != 2 {
		t.Fatalf("%d obligations count for the cell, want the client's and the host's: %v", n, obligationsOf(t, rt, id))
	}
}
