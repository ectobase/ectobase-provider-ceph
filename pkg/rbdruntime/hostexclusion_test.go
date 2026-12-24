// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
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

// lostHost is a Fence up to upTo of a host that is lost, at addrs.
func lostHost(id string, upTo int64, addrs ...string) *volumeruntimev1alpha1.FenceRequest {
	return &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: "HostLost", HostAddresses: addrs, HostExclusionRequired: true}
}

func fenceOK(t *testing.T, rt *Runtime, req *volumeruntimev1alpha1.FenceRequest, what string) {
	t.Helper()
	if _, err := rt.Fence(t.Context(), req); err != nil {
		t.Fatalf("Fence %s: %v", what, err)
	}
}

// fenceUnproved checks that the Fence is HOST_ADDRESSES_REQUIRED, names each of
// want, and none of not.
func fenceUnproved(t *testing.T, rt *Runtime, req *volumeruntimev1alpha1.FenceRequest, what string, want []string, not ...string) {
	t.Helper()
	_, err := rt.Fence(t.Context(), req)
	expectReason(t, err, eristatus.ReasonHostAddressesRequired, "Fence "+what)
	for _, w := range want {
		if !strings.Contains(err.Error(), w) {
			t.Fatalf("Fence %s: %v; want it to name %s", what, err, w)
		}
	}
	for _, n := range not {
		if strings.Contains(err.Error(), n) {
			t.Fatalf("Fence %s: %v; it names %s", what, err, n)
		}
	}
}

// TestFenceOfALostHostNeedsItsAddresses: without the address the holder's
// credential was good from, or with another host's only, everything of the Fence
// is durable but its answer; with it, or an operator's word, it is OK.
func TestFenceOfALostHostNeedsItsAddresses(t *testing.T) {
	for _, vouched := range []bool{false, true} {
		t.Run(map[bool]string{false: "by address", true: "by an operator's word"}[vouched], func(t *testing.T) {
			rt := newRuntime(t)
			id, att, addr, other := newReadyVolume(t, rt), newAttachmentID(), lostAddr(), lostAddr()
			releaseLater(t, rt, id)
			holderAt(t, rt, publishReq(att, id, 1, active), addr)

			fenceUnproved(t, rt, lostHost(id, 1), "without an address", []string{addr})
			fenceUnproved(t, rt, lostHost(id, 1, other), "with another host's address", []string{addr})
			if !slices.Contains(blocklistedRanges(t), other+":0/32") {
				t.Fatal("the address that the refused Fence named is not blocklisted")
			}
			if users := usersOf(t, att); len(users) != 0 {
				t.Fatalf("the refused Fence left the holder's users %v", users)
			}
			again := newRuntime(t)
			_, err := again.Publish(t.Context(), publishReq(att, id, 1, active))
			expectReason(t, err, eristatus.ReasonFenced, "Publish of the fenced epoch after a restart")
			fenceUnproved(t, again, lostHost(id, 1), "after a restart", []string{addr})
			// The cell gives the attachment up, or its host speaks up: neither
			// drops the exclusion that is owed.
			word, err := letsGo(again, att, id)
			if err != nil {
				t.Fatal(err)
			}
			for _, signed := range [][]*corev1alpha1.SignedStatement{nil, word} {
				_, err := again.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: id, Epoch: 1, Statements: signed})
				expectCode(t, err, codes.Unavailable, "Unpublish of a holder whose Fence is not in effect")
			}
			fenceUnproved(t, again, lostHost(id, 1), "after an Unpublish", []string{addr})

			if vouched {
				req := lostHost(id, 1)
				req.HostExclusionRequired = false
				fenceOK(t, again, req, "that an operator vouched for")
			} else {
				fenceOK(t, again, lostHost(id, 1, addr), "with the host's address")
			}
			if err := unpublish(again, att, id); err != nil {
				t.Fatalf("Unpublish once the Fence is in effect: %v", err)
			}
			// Settled: the next holder's Fence asks for its host only, also
			// once an operator released what the first left.
			releaseWhere(t, testConfig(t), func(o FenceObligation) bool { return o.Volume == id })
			next, nextAddr := newAttachmentID(), lostAddr()
			holderAt(t, again, publishReq(next, id, 2, active), nextAddr)
			fenceOK(t, again, lostHost(id, 2, nextAddr), "of the next holder's host")
		})
	}
}

// TestFenceAsksForEveryAddressOfACredential: the caps followed the host to
// another address, and a client at the first may hold a ticket all the same.
func TestFenceAsksForEveryAddressOfACredential(t *testing.T) {
	rt := newRuntime(t)
	id, first, second := newReadyVolume(t, rt), lostAddr(), lostAddr()
	releaseLater(t, rt, id)
	bound := holderAt(t, rt, publishReq(newAttachmentID(), id, 1, active), first)
	bound.Addresses = []string{second}
	authorize(t, rt, bound)
	fenceUnproved(t, rt, lostHost(id, 1, second), "with the last address only", []string{first}, second)
	fenceOK(t, rt, lostHost(id, 1, first, second), "with both")
}

// TestFenceOfAHolderWithoutAWriter: one that never had a user, or read-only caps
// only, needs no address.
func TestFenceOfAHolderWithoutAWriter(t *testing.T) {
	rt := newRuntime(t)
	t.Run("never authorized", func(t *testing.T) {
		id, att := newReadyVolume(t, rt), newAttachmentID()
		t.Cleanup(func() { _ = unpublish(rt, att, id) })
		if _, err := rt.Publish(t.Context(), publishReq(att, id, 1, active)); err != nil {
			t.Fatal(err)
		}
		fenceOK(t, rt, lostHost(id, 1), "of a holder that was never authorized")
	})
	t.Run("read-only", func(t *testing.T) {
		id := newReadyVolume(t, rt)
		req := publishReq(newAttachmentID(), id, 1, active)
		req.ReadOnly = true
		holderAt(t, rt, req, lostAddr())
		fenceOK(t, rt, lostHost(id, 1), "of a read-only holder")
	})
}

// TestFenceAfterARebind: the earlier host let go, so a lost later one is excluded
// by its own address.
func TestFenceAfterARebind(t *testing.T) {
	rt := newRuntime(t)
	id, first, second := newReadyVolume(t, rt), lostAddr(), lostAddr()
	releaseLater(t, rt, id)
	bound := rebound(holderAt(t, rt, publishReq(newAttachmentID(), id, 1, active), first))
	bound.Addresses = []string{second}
	rebind(t, rt, bound)
	fenceUnproved(t, rt, lostHost(id, 1, first), "with the earlier host's address", []string{second}, first)
	fenceOK(t, rt, lostHost(id, 1, second), "with the later host's")
}

// TestFenceDuringALiveMigration: a Fence covers the source and the target, of
// which one host is lost. It asks for the address of every one that may write and
// that did not let go, and of no other.
func TestFenceDuringALiveMigration(t *testing.T) {
	const src, tgt = "source", "target"
	for _, c := range []struct {
		what string
		// released: the source's host let go. crash is the fault point the
		// Promote dies at; "-": no Promote.
		released bool
		crash    string
		needs    []string
	}{
		{"before the source is released", false, "-", []string{src}},
		{"before the Promote", true, "-", nil},
		{"the Promote died after the target's upgrade", true, "rbdruntime.grant.given", []string{tgt}},
		{"after the Promote", true, "", []string{tgt}},
	} {
		t.Run(c.what, func(t *testing.T) {
			// Hosts of its own each time: a fence that stands on one would
			// serve the next volume too.
			migrated := func(t *testing.T) (*Runtime, string, map[string]string) {
				t.Helper()
				rt, addrs := newRuntime(t), map[string]string{src: lostAddr(), tgt: lostAddr()}
				id, target2 := newReadyVolume(t, rt), newAttachmentID()
				releaseLater(t, rt, id)
				source := newAttachmentID()
				holderAt(t, rt, publishReq(source, id, 1, active), addrs[src])
				holderAt(t, rt, publishReq(target2, id, 2, target), addrs[tgt])
				if c.released {
					if err := unpublish(rt, source, id); err != nil {
						t.Fatal(err)
					}
				}
				if c.crash == "-" {
					return rt, id, addrs
				}
				if c.crash != "" {
					defer faults.Set(c.crash, func() error { return errors.New("crash") })()
				}
				if _, err := rt.Promote(t.Context(), promoteReq(target2, id, 2)); (err != nil) != (c.crash != "") {
					t.Fatalf("Promote: %v", err)
				}
				return rt, id, addrs
			}
			rt, id, addrs := migrated(t)
			var named []string
			for _, who := range c.needs {
				named = append(named, addrs[who])
			}
			fenceOK(t, rt, lostHost(id, 2, named...), "with what is needed")
			for _, who := range c.needs {
				rt, id, addrs := migrated(t)
				// Both hosts' addresses, but for the one.
				var rest []string
				for w, a := range addrs {
					if w != who {
						rest = append(rest, a)
					}
				}
				fenceUnproved(t, rt, lostHost(id, 2, rest...), "without the "+who+"'s address", []string{addrs[who]}, rest...)
				// An operator's word for the lost hosts ends it.
				fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 2, Reason: "Manual"}, "without the lost hosts' exclusion")
			}
		})
	}
}

// TestFenceOfARangeAfterADrain: the cell moved the machine from h1 to h2, which
// is lost then. Central's Fence of the whole range names h2 only: h1 let go.
func TestFenceOfARangeAfterADrain(t *testing.T) {
	rt := newRuntimeWith(t, delegating(t))
	drained := func(t *testing.T) (id string, d *corev1alpha1.Delegation, h1, h2 string) {
		t.Helper()
		id, d = newDelegated(t, rt, "cell-"+randHex(4))
		h1, h2 = lostAddr(), lostAddr()
		for i, addr := range []string{h1, h2} {
			att := cellHolder(t, rt, id, d, 11+int64(i), addr)
			if i == 0 {
				req := cellUnpublish(id, d, att)
				var err error
				if req.Statements, err = letsGo(rt, att.GetAttachmentId(), id); err != nil {
					t.Fatal(err)
				}
				if _, err := rt.Unpublish(t.Context(), req); err != nil {
					t.Fatal(err)
				}
			}
		}
		return id, d, h1, h2
	}
	id, d, _, h2 := drained(t)
	fenceOK(t, rt, wholeRange(lostHost(id, 0, h2), d), "of the range with h2's address")
	id, d, h1, h2 := drained(t)
	fenceUnproved(t, rt, wholeRange(lostHost(id, 0, h1), d), "of the range with h1's address", []string{h2}, h1)
}

// TestACellsFenceNamesNoOlderHolder: the holder from before the delegation was
// central's to exclude, on a host that may be another cell's.
func TestACellsFenceNamesNoOlderHolder(t *testing.T) {
	rt := newRuntimeWith(t, delegating(t))
	id, addr := newReadyVolume(t, rt), lostAddr()
	releaseLater(t, rt, id)
	holderAt(t, rt, publishReq(newAttachmentID(), id, 5, active), addr)
	fenceOK(t, rt, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 5}, "of central's holder")
	d := delegate(t, rt, id, "cell-"+randHex(4))
	req := lostHost(id, 11)
	req.Delegation = refOf(d)
	fenceOK(t, rt, req, "of the cell, which published nothing")
}

// TestALostHostsAddressThatIsNotBlocklisted fails the Fence, also if the holder's
// own is: a range, or the cluster's own.
func TestALostHostsAddressThatIsNotBlocklisted(t *testing.T) {
	rt := newRuntime(t)
	for _, bad := range []string{"198.51.100.0/24", testHostAddr} {
		t.Run(bad, func(t *testing.T) {
			id, addr := newReadyVolume(t, rt), lostAddr()
			releaseLater(t, rt, id)
			holderAt(t, rt, publishReq(newAttachmentID(), id, 1, active), addr)
			fenceUnproved(t, rt, lostHost(id, 1, addr, bad), "with an address that is not blocklisted", []string{bad})
			fenceOK(t, rt, lostHost(id, 1, addr), "without it")
		})
	}
}

// TestFenceJoinsTheHostsStandingFence: another volume's Fence blocklisted the
// host already. This one needs no address, and owes the entry too: the other's
// release leaves it.
func TestFenceJoinsTheHostsStandingFence(t *testing.T) {
	rt := newRuntime(t)
	addr := lostAddr()
	var ids []string
	for range 2 {
		id := newReadyVolume(t, rt)
		releaseLater(t, rt, id)
		holderAt(t, rt, publishReq(newAttachmentID(), id, 1, active), addr)
		ids = append(ids, id)
	}
	fenceOK(t, rt, lostHost(ids[0], 1, addr), "of the first volume")
	fenceOK(t, rt, lostHost(ids[1], 1), "of the second, without an address")
	obligationOf(t, rt, ids[1], "host/"+addr)
	releaseWhere(t, testConfig(t), func(o FenceObligation) bool { return o.Volume == ids[0] })
	if !slices.Contains(blocklistedRanges(t), addr+":0/32") {
		t.Fatal("the release of the first volume's obligation lifted the second's exclusion")
	}
}

// wholeRange makes req central's Fence of all of d.
func wholeRange(req *volumeruntimev1alpha1.FenceRequest, d *corev1alpha1.Delegation) *volumeruntimev1alpha1.FenceRequest {
	req = proto.CloneOf(req)
	req.UpToEpoch, req.EndsDelegation = d.GetUpToEpoch(), endedOf(d)
	return req
}
