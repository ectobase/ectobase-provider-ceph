// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// delegate gives cell the epochs 11 to 1000 of volume id. When the test ends,
// central takes them back.
func delegate(t testing.TB, rt *Runtime, id, cell string) *corev1alpha1.Delegation {
	t.Helper()
	d := newDelegation(cell)
	delegateAs(t, rt, id, d)
	return d
}

func delegateAs(t testing.TB, rt *Runtime, id string, d *corev1alpha1.Delegation) {
	t.Helper()
	if _, err := rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: id, Delegation: d}); err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	t.Cleanup(func() { endDelegation(rt, id, d) })
}

// endDelegation ends d, whatever the cell holds: a volume of a test ends with it.
func endDelegation(rt *Runtime, id string, d *corev1alpha1.Delegation) {
	_, _ = rt.Fence(context.Background(), wholeRange(&volumeruntimev1alpha1.FenceRequest{VolumeId: id, Reason: "Manual"}, d))
	_, _ = rt.Unpublish(context.Background(), baseRelease(id, d))
}

// twoOfOneBase is two volumes delegated with the same base attachment id, which
// nothing here forbids: the cell's attachments of both have the same names.
func twoOfOneBase(t testing.TB, rt *Runtime) (one, two string, d *corev1alpha1.Delegation) {
	t.Helper()
	one, two, d = newFreeVolume(t, rt), newFreeVolume(t, rt), newDelegation("cell-1")
	for _, id := range []string{one, two} {
		releaseLater(t, rt, id)
		delegateAs(t, rt, id, d)
	}
	return one, two, d
}

func newDelegation(cell string) *corev1alpha1.Delegation {
	return &corev1alpha1.Delegation{AssignmentUid: "assignment-" + randHex(4), CellUid: cell, BaseAttachmentId: "base-" + randHex(6), BaseEpoch: 10, UpToEpoch: 1000}
}

// newDelegated is a new volume delegated to cell, its obligations released when
// the test ends.
func newDelegated(t testing.TB, rt *Runtime, cell string) (string, *corev1alpha1.Delegation) {
	t.Helper()
	id := newFreeVolume(t, rt)
	releaseLater(t, rt, id)
	return id, delegate(t, rt, id, cell)
}

func refOf(d *corev1alpha1.Delegation) *corev1alpha1.DelegationRef {
	return &corev1alpha1.DelegationRef{AssignmentUid: d.GetAssignmentUid(), CellUid: d.GetCellUid()}
}

func endedOf(d *corev1alpha1.Delegation) *corev1alpha1.EndedDelegation {
	return &corev1alpha1.EndedDelegation{AssignmentUid: d.GetAssignmentUid(), UpToEpoch: d.GetUpToEpoch()}
}

// baseRelease is central's release of d's base grant.
func baseRelease(id string, d *corev1alpha1.Delegation) *volumeruntimev1alpha1.UnpublishRequest {
	return &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: d.GetBaseAttachmentId(), VolumeId: id, Epoch: d.GetBaseEpoch(), EndsDelegation: endedOf(d)}
}

// cellPublish is the cell's Publish at epoch.
func cellPublish(id string, d *corev1alpha1.Delegation, epoch int64) *volumeruntimev1alpha1.PublishRequest {
	return &volumeruntimev1alpha1.PublishRequest{AttachmentId: fmt.Sprintf("%s.%d", d.GetBaseAttachmentId(), epoch), VolumeId: id, Epoch: epoch, Mode: active, Delegation: refOf(d)}
}

// cellBind is the first binding of what pub publishes, to a host at addr.
func cellBind(pub *volumeruntimev1alpha1.PublishRequest, addr string) *volumeruntimev1alpha1.AuthorizeHostRequest {
	req := bindReq(pub)
	req.Addresses = []string{addr}
	return req
}

// cellHolder is the cell's attachment at epoch, on a host at addr.
func cellHolder(t testing.TB, rt *Runtime, id string, d *corev1alpha1.Delegation, epoch int64, addr string) *volumeruntimev1alpha1.AuthorizeHostRequest {
	t.Helper()
	pub := cellPublish(id, d, epoch)
	if _, err := rt.Publish(t.Context(), pub); err != nil {
		t.Fatalf("the cell's Publish: %v", err)
	}
	bound := cellBind(pub, addr)
	authorize(t, rt, bound)
	return bound
}

func cellUnpublish(id string, d *corev1alpha1.Delegation, held *volumeruntimev1alpha1.AuthorizeHostRequest) *volumeruntimev1alpha1.UnpublishRequest {
	return &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: held.GetAttachmentId(), VolumeId: id, Epoch: held.GetEpoch(), Delegation: refOf(d)}
}

// TestReleaseOfABaseGrantNeedsTheCellsHosts: central's release of the base grant
// is refused, and cuts nobody off, while a host holds an attachment of the range.
// The cell releases it, or central's Fence of the range ends it; the obligations
// of writers fenced before stay.
func TestReleaseOfABaseGrantNeedsTheCellsHosts(t *testing.T) {
	rt := newRuntimeWith(t, testConfig(t))
	id, d := newDelegated(t, rt, "cell-"+randHex(4))
	first := cellHolder(t, rt, id, d, 11, testHostAddr)
	img := lockerWriter(t, authorizeAgain(t, rt, first), id)
	fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Reason: "Manual", Delegation: refOf(d)}, "of the cell")
	if tryWrite(img, 2) == nil {
		t.Fatal("the fenced writer writes")
	}
	old := obligationsOf(t, rt, id)
	if len(old) == 0 {
		t.Fatal("the Fence of a running writer left no obligation")
	}
	second := cellHolder(t, rt, id, d, 12, testHostAddr)
	img = lockerWriter(t, authorizeAgain(t, rt, second), id)

	_, err := rt.Unpublish(t.Context(), baseRelease(id, d))
	expectReason(t, err, eristatus.ReasonReleaseRequired, "the release of the base grant beside the cell's writer")
	if err := tryWrite(img, 3); err != nil {
		t.Fatalf("the cell's writer after the refused release: %v", err)
	}
	letGo := cellUnpublish(id, d, second)
	if letGo.Statements, err = letsGo(rt, second.GetAttachmentId(), id); err != nil {
		t.Fatal(err)
	}
	_ = img.Close()
	if _, err := rt.Unpublish(t.Context(), letGo); err != nil {
		t.Fatalf("the cell's Unpublish: %v", err)
	}
	for range 2 {
		if _, err := rt.Unpublish(t.Context(), baseRelease(id, d)); err != nil {
			t.Fatalf("the release of the base grant: %v", err)
		}
	}
	if now := obligationsOf(t, rt, id); !slices.EqualFunc(now, old, func(a, b FenceObligation) bool { return a.ID == b.ID }) {
		t.Errorf("obligations after the release %+v, want the first writer's %+v", now, old)
	}
	_, err = rt.Publish(t.Context(), cellPublish(id, d, 13))
	expectReason(t, err, eristatus.ReasonDelegationEnded, "the cell's Publish after the release")
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatalf("DeleteVolume after the release: %v", err)
	}
}

// authorizeAgain repeats req and returns its credential.
func authorizeAgain(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.AuthorizeHostRequest) string {
	t.Helper()
	return authorize(t, rt, req)
}

// TestDelegateNeedsNamesTheCellCanUse: a base attachment id whose cell
// attachments would be no valid cephx users.
func TestDelegateNeedsNamesTheCellCanUse(t *testing.T) {
	rt := newRuntimeWith(t, testConfig(t))
	d := newDelegation("cell")
	d.BaseAttachmentId = strings.Repeat("a", 61)
	_, err := rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: newFreeVolume(t, rt), Delegation: d})
	expectCode(t, err, codes.InvalidArgument, "Delegate with a base attachment id that is too long")
}

// TestACellsErrorsNameNothingOfOthers: an incident on another volume, and a
// failure of Ceph's, reach a cell as a reason, without their text; central
// gets it.
func TestACellsErrorsNameNothingOfOthers(t *testing.T) {
	rt := newRuntimeWith(t, testConfig(t))
	id, d := newDelegated(t, rt, "cell-"+randHex(4))
	pub := cellPublish(id, d, 11)
	if _, err := rt.Publish(t.Context(), pub); err != nil {
		t.Fatal(err)
	}
	logged := func(what, text string) {
		t.Helper()
		if why := whyRefused(); !strings.Contains(why, text) {
			t.Errorf("%s: the provider's log says %q, want it to have %q", what, why, text)
		}
	}

	end := openIncident(rt)(t, conformance.IncidentScopes[1], "", nil)
	_, err := rt.Publish(t.Context(), pub)
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "the cell's Publish during an incident")
	if strings.Contains(err.Error(), "test-") {
		t.Errorf("the cell's error names the incident: %v", err)
	}
	logged("an incident", "test-")
	end()

	rt.beforeGrant = func() error { return errors.New("client.secret of the grant") }
	_, err = rt.AuthorizeHost(t.Context(), cellBind(pub, testHostAddr))
	expectCode(t, err, codes.Unavailable, "the cell's AuthorizeHost when Ceph fails")
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("the cell's error has the text of Ceph's: %v", err)
	}
	logged("the AuthorizeHost", "client.secret of the grant")
	rt.beforeGrant = nil

	authorize(t, rt, cellBind(pub, testHostAddr))
	defer faults.Set("rbdruntime.entries.recorded", func() error { return errors.New("client.secret of 192.0.2.77") })()
	_, err = rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Reason: "Manual", Delegation: refOf(d)})
	expectReason(t, err, eristatus.ReasonUnsupported, "the cell's Fence when Ceph fails")
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("the cell's error has the text of Ceph's: %v", err)
	}
	logged("the Fence", "client.secret of 192.0.2.77")
	_, err = rt.Fence(t.Context(), wholeRange(&volumeruntimev1alpha1.FenceRequest{VolumeId: id, Reason: "Manual"}, d))
	expectReason(t, err, eristatus.ReasonUnsupported, "central's Fence when Ceph fails")
	if !strings.Contains(err.Error(), "secret") {
		t.Errorf("central's error does not have the text of Ceph's: %v", err)
	}
}

// TestAStaleHostIsItsCells: a host incarnation that one cell replaced says
// nothing about another cell's host of the same name and UID.
func TestAStaleHostIsItsCells(t *testing.T) {
	rt := newRuntime(t)
	id := newFreeVolume(t, rt)
	releaseLater(t, rt, id)
	d := delegate(t, rt, id, "cell-1")
	bound := holderAt(t, rt, cellPublish(id, d, 11), testHostAddr)
	replaced := proto.CloneOf(bound.GetHost())
	next := rebound(bound)
	next.Host = &corev1alpha1.HostIncarnation{Name: replaced.GetName(), Uid: "host-a-uid-2", Generation: "gen-a-2"}
	rebind(t, rt, next)
	if err := unpublish(rt, bound.GetAttachmentId(), id); err != nil {
		t.Fatal(err)
	}

	pub := cellPublish(id, d, 12)
	t.Cleanup(func() { _ = unpublish(rt, pub.GetAttachmentId(), id) })
	if _, err := rt.Publish(t.Context(), pub); err != nil {
		t.Fatal(err)
	}
	_, err := rt.AuthorizeHost(t.Context(), bindReq(pub))
	expectReason(t, err, eristatus.ReasonStaleHostIncarnation, "AuthorizeHost on the replaced host")

	// No host of the first cell got a credential of the second attachment.
	if err := unpublish(rt, pub.GetAttachmentId(), id); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Unpublish(t.Context(), baseRelease(id, d)); err != nil {
		t.Fatal(err)
	}
	second := newDelegation("cell-2")
	second.BaseEpoch, second.UpToEpoch = d.GetUpToEpoch()+1, 2000
	delegateAs(t, rt, id, second)
	cellHolder(t, rt, id, second, 1002, testHostAddr)
}

// TestAStoredHolderWithoutADelegation: a record may still name a holder of central's,
// from before only cells published. Nobody publishes or authorizes it again, also
// after a restart, and it keeps every cell out. Central's Fence, or its Unpublish on
// the word of the holder's host, ends it.
func TestAStoredHolderWithoutADelegation(t *testing.T) {
	for _, way := range []string{"Fence", "Unpublish"} {
		t.Run(way, func(t *testing.T) {
			first := newRuntimeWith(t, testConfig(t))
			id, d := newDelegated(t, first, "cell-"+randHex(4))
			pub := cellPublish(id, d, 11)
			held := cellHolder(t, first, id, d, 11, testHostAddr)
			img := lockerWriter(t, authorize(t, first, held), id)
			changeRecord(t, first, id, func(rec *record) { rec.Tracker.Delegation = nil })

			next := newDelegation("cell-" + randHex(4))
			next.BaseEpoch = 20
			delegateNext := func(rt *Runtime) error {
				_, err := rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: id, Delegation: next})
				return err
			}
			rt := newRuntimeWith(t, testConfig(t)) // the provider restarted
			for _, ref := range []*corev1alpha1.DelegationRef{nil, refOf(d)} {
				pub, held := proto.CloneOf(pub), proto.CloneOf(held)
				pub.Delegation, held.Delegation = ref, ref
				_, err := rt.Publish(t.Context(), pub)
				expectReason(t, err, eristatus.ReasonNotDelegated, fmt.Sprintf("Publish of the holder with delegation %v", ref))
				_, err = rt.AuthorizeHost(t.Context(), held)
				expectReason(t, err, eristatus.ReasonNotDelegated, fmt.Sprintf("AuthorizeHost of the holder with delegation %v", ref))
			}
			expectReason(t, delegateNext(rt), eristatus.ReasonInUse, "Delegate beside the holder")
			release := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: held.GetAttachmentId(), VolumeId: id, Epoch: 11}
			_, err := rt.Unpublish(t.Context(), release)
			expectReason(t, err, eristatus.ReasonReleaseRequired, "Unpublish without the host's word")
			expectReason(t, delegateNext(rt), eristatus.ReasonInUse, "Delegate after the refused Unpublish")
			if err := tryWrite(img, 2); err != nil {
				t.Fatalf("the holder's write after all of that: %v", err)
			}

			if way == "Fence" {
				fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Reason: "Manual"}, "of the holder")
				if tryWrite(img, 3) == nil {
					t.Fatal("the fenced holder writes")
				}
			} else {
				if release.Statements, err = letsGo(rt, held.GetAttachmentId(), id); err != nil {
					t.Fatal(err)
				}
				_ = img.Close()
				if _, err := rt.Unpublish(t.Context(), release); err != nil {
					t.Fatalf("Unpublish on the host's word: %v", err)
				}
			}
			if err := delegateNext(rt); err != nil {
				t.Fatalf("Delegate once the holder ended: %v", err)
			}
			t.Cleanup(func() { endDelegation(rt, id, next) })
			lockerWriter(t, authorize(t, rt, cellHolder(t, rt, id, next, 21, testHostAddr)), id)
		})
	}
}
