// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"fmt"
	"math/rand/v2"
	"net/netip"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

const (
	over   = corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER
	cutOff = corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF
)

// lostAddr is the address of a host no client of the tests is on (RFC 2544).
func lostAddr() string {
	return fmt.Sprintf("198.18.%d.%d", rand.IntN(256), 1+rand.IntN(254))
}

// holderAt publishes req and authorizes it on a host at addr.
func holderAt(t *testing.T, rt *Runtime, req *volumeruntimev1alpha1.PublishRequest, addr string) *volumeruntimev1alpha1.AuthorizeHostRequest {
	t.Helper()
	t.Cleanup(func() { _ = unpublish(rt, req.GetAttachmentId(), req.GetVolumeId()) })
	if _, err := rt.Publish(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	bound := bindReq(req)
	bound.Addresses = []string{addr}
	authorize(t, rt, bound)
	return bound
}

// hostLost is the cell's Fence up to upTo after the host is lost.
func hostLost(id string, upTo int64) *volumeruntimev1alpha1.FenceRequest {
	req := fenceReq(id, upTo, "HostLost")
	req.HostExclusionRequired = true
	return req
}

func fenceOK(t *testing.T, rt *Runtime, req *volumeruntimev1alpha1.FenceRequest, what string) {
	t.Helper()
	if _, err := rt.Fence(t.Context(), req); err != nil {
		t.Fatalf("Fence %s: %v", what, err)
	}
}

// wholeRange makes req central's Fence of all of d.
func wholeRange(req *volumeruntimev1alpha1.FenceRequest, d *corev1alpha1.Delegation) *volumeruntimev1alpha1.FenceRequest {
	req = proto.CloneOf(req)
	req.UpToEpoch, req.EndsDelegation = d.GetUpToEpoch(), endedOf(d)
	return req
}

// addressOf is the address that a credential's clients state.
func addressOf(t testing.TB, credential string) netip.Addr {
	t.Helper()
	_, _, address := splitCredential(t, credential)
	return address
}

// blockedNow reports whether every client that states ip is on the OSD blocklist
// until 2106.
func blockedNow(t testing.TB, ip netip.Addr) bool {
	t.Helper()
	return untilCephLatest(listedUntil(t)[clientEntry(ip)])
}

// TestALostHostLeavesNothingForAnOperator: a host is lost with several attachments:
// one that writes, one whose client nobody saw, and one that never had a client. Their
// Fences finish without another word of the host. They leave a block each, and nothing
// that counts toward the cell's limit, or that anybody has to release: the volumes are
// used on, and deleted, and the same host gets new attachments once it is back, though
// it never says anything of the old ones.
func TestALostHostLeavesNothingForAnOperator(t *testing.T) {
	cfg := testConfig(t)
	cfg.FenceObligationLimit = 1
	rt := newRuntimeWith(t, cfg)
	cell := "cell-" + randHex(4)
	lost := &corev1alpha1.HostIncarnation{Name: "worker2", Uid: "worker2-uid", Generation: "gen-" + randHex(8)}
	type held struct {
		vol, att string
		d        *corev1alpha1.Delegation
		address  netip.Addr
	}
	var all []held
	hold := func(vol string, d *corev1alpha1.Delegation, epoch int64, host *corev1alpha1.HostIncarnation) (held, string) {
		t.Helper()
		req := cellPublish(vol, d, epoch)
		if _, err := rt.Publish(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		bound := bindReq(req)
		bound.Host = host
		credential := authorize(t, rt, bound)
		return held{vol: vol, att: req.GetAttachmentId(), d: d, address: addressOf(t, credential)}, credential
	}
	var writers []*writer
	for i := range 3 {
		vol, d := newDelegated(t, rt, cell)
		h, credential := hold(vol, d, 11, lost)
		all = append(all, h)
		if i < 2 {
			writers = append(writers, writerAs(t, credential, vol))
		}
	}
	for i, h := range all {
		req := hostLost(h.vol, 11)
		req.Delegation = refOf(h.d)
		fenceOK(t, rt, req, "of a volume of the lost host")
		if !blockedNow(t, h.address) {
			t.Fatalf("the clients of attachment %d are not cut off", i)
		}
		// Core forgets the attachment then. Its host says nothing.
		if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: h.att, VolumeId: h.vol, Epoch: 11, Delegation: refOf(h.d)}); err != nil {
			t.Fatalf("Unpublish without the lost host's word: %v", err)
		}
	}
	for _, w := range writers {
		w.expectCutOff(t, "the Fence")
	}

	fi, err := rt.FenceIntegrity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if n := fi.Obligations[cell]; n != 0 || !fi.Healthy {
		t.Fatalf("%d obligations are left for the cell, healthy %v", n, fi.Healthy)
	}
	back := proto.CloneOf(lost)
	back.Generation = "gen-" + randHex(8)
	resp, err := rt.AssessHosts(t.Context(), &volumeruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: []*corev1alpha1.HostTarget{{Host: back, Addresses: []string{testHostAddr}}}})
	if err != nil || !resp.GetHosts()[0].GetReady() {
		t.Fatalf("the host that is back: %v, %v; want it Ready", resp, err)
	}
	for _, h := range all {
		next, credential := hold(h.vol, h.d, 12, back)
		writerAs(t, credential, h.vol)
		if err := unpublish(rt, next.att, h.vol); err != nil {
			t.Fatal(err)
		}
		if !blockedNow(t, h.address) {
			t.Fatalf("the block of %s went, and nobody said that its clients are gone", h.address)
		}
	}
}

// TestAFenceOfAWholeAssignmentKnowsTheCellsAttachments: a cell takes and moves the
// volume that was delegated to it without asking central. Central's Fence of the
// assignment names no attachment, and central never heard of any. It cuts off every
// address that the cell's credentials came with and whose host did not let go. The
// addresses are the provider's: central and cell get none twice.
func TestAFenceOfAWholeAssignmentKnowsTheCellsAttachments(t *testing.T) {
	rt, cells := newRuntimeWith(t, testConfig(t)), newRuntimeWith(t, testConfig(t))
	id := newFreeVolume(t, rt)
	releaseLater(t, rt, id)
	before := newDelegation("cell-" + randHex(4))
	before.BaseEpoch, before.UpToEpoch = 1, 9
	delegateAs(t, rt, id, before)
	first := cellHolder(t, rt, id, before, 2, testHostAddr)
	seen := map[netip.Addr]bool{addressOf(t, authorize(t, rt, first)): true}
	if err := unpublish(rt, first.GetAttachmentId(), id); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Unpublish(t.Context(), baseRelease(id, before)); err != nil {
		t.Fatal(err)
	}
	d := delegate(t, rt, id, "cell-"+randHex(4))
	host := func(n int) *corev1alpha1.HostIncarnation {
		return &corev1alpha1.HostIncarnation{Name: "cell-host", Uid: "uid", Generation: fmt.Sprintf("gen-%d-%s", n, randHex(6))}
	}
	take := func(epoch int64, on *corev1alpha1.HostIncarnation) (*volumeruntimev1alpha1.AuthorizeHostRequest, string) {
		t.Helper()
		pub := cellPublish(id, d, epoch)
		if _, err := cells.Publish(t.Context(), pub); err != nil {
			t.Fatal(err)
		}
		bound := cellBind(pub, testHostAddr)
		bound.Host = on
		credential := authorize(t, cells, bound)
		if ip := addressOf(t, credential); seen[ip] {
			t.Fatalf("the address %s was given twice", ip)
		} else {
			seen[ip] = true
		}
		return bound, credential
	}
	// The cell fences one, moves the next, and one runs.
	_, credential := take(11, host(1))
	fenced, one := addressOf(t, credential), writerAs(t, credential, id)
	fenceOK(t, cells, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Reason: "Manual", Delegation: refOf(d)}, "of the cell")
	moved, credential := take(12, host(2))
	letGo := addressOf(t, credential)
	next := letGoFor(t, cells, rebound(moved))
	credential = authorize(t, cells, next)
	runs, two := addressOf(t, credential), writerAs(t, credential, id)
	if err := two.write(); err != nil {
		t.Fatal(err)
	}

	whole := wholeRange(&volumeruntimev1alpha1.FenceRequest{VolumeId: id, Reason: "CellLost"}, d)
	fenceOK(t, rt, whole, "of the whole assignment")
	one.expectCutOff(t, "the cell's Fence")
	two.expectCutOff(t, "central's Fence")
	if !blockedNow(t, fenced) || !blockedNow(t, runs) || blockedNow(t, letGo) {
		t.Fatalf("blocked: the fenced one %v, the running one %v, the one let go %v", blockedNow(t, fenced), blockedNow(t, runs), blockedNow(t, letGo))
	}
	after := newDelegation("cell-" + randHex(4))
	after.BaseEpoch, after.UpToEpoch = d.GetUpToEpoch()+1, 2000
	delegateAs(t, rt, id, after)
	cellHolder(t, rt, id, after, 1002, testHostAddr)
}

// TestALostRecordLetsNobodyIn: the cluster's fence record is lost and made anew. The
// blocks stand, no client gets a blocked address, and a volume that a lost host still
// holds waits for its own Fence.
func TestALostRecordLetsNobodyIn(t *testing.T) {
	c, err := cephtest.StartWith(t.Context(), cephtest.Options{Mons: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	cfg := testConfig(t)
	cfg.ConfPath, cfg.KeyringPath, cfg.Pool = c.ConfPath, c.KeyringPath, c.Pool
	rt := newRuntimeWith(t, cfg)
	host := &corev1alpha1.HostIncarnation{Name: "host-x", Uid: "x-uid", Generation: "x-" + randHex(8)}
	hold := func(id string) *volumeruntimev1alpha1.AuthorizeHostRequest {
		t.Helper()
		if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
			t.Fatal(err)
		}
		delegateAs(t, rt, id, delegationOf(id))
		req := publishReq(id, 11, active)
		if _, err := rt.Publish(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		bound := bindReq(req)
		bound.Host = host
		authorize(t, rt, bound)
		return bound
	}
	id, other, free := newVolumeID(t), newVolumeID(t), newVolumeID(t)
	hold(id)
	if _, err := rt.CreateVolume(t.Context(), createReq(free, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	delegateAs(t, rt, free, delegationOf(free))
	cut := hold(other)
	rec, _ := recordOf(t, rt, other)
	address := rec.Attachments[cut.GetAttachmentId()].Addresses[0]
	fenceOK(t, rt, hostLost(other, 11), "of another volume of the host")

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
	next := publishReq(id, 12, active)
	_, err = rt.Publish(t.Context(), publishReq(free, 11, active))
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "a Publish while the record is lost")
	got, err := rt.ReestablishRecord(t.Context(), "deleted by the test")
	if err != nil {
		t.Fatal(err)
	}
	acknowledge(t, rt, got.Incident.ID)
	resolveVolume(t, rt, got.Incident.ID, id, other, free)
	if o, err := rt.readFenceRecord(); err != nil || !o.blocks(address) {
		t.Fatalf("after the record was made anew: %+v, %v; want the block of %s", o, err, address)
	}
	authorizeNext := func() error {
		if _, err := rt.Publish(t.Context(), next); err != nil {
			return err
		}
		_, err := rt.AuthorizeHost(t.Context(), bindReq(next))
		return err
	}
	expectReason(t, authorizeNext(), eristatus.ReasonInUse, "the next holder beside the lost host's")
	fenceOK(t, rt, hostLost(id, 11), "of its own volume")
	if err := authorizeNext(); err != nil {
		t.Fatalf("the next holder after the Fence: %v", err)
	}
}
