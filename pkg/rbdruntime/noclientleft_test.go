// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"slices"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// noneLeft is the word of attachment f.att's host that no client of it is left,
// without a name: a failed Stage's is one that the host never learns of.
func (f *boundFixture) noneLeft(t *testing.T, outcome corev1alpha1.ReleaseOutcome, settled bool) []*corev1alpha1.SignedStatement {
	t.Helper()
	signed, err := saysOf(f.rt, f.att, f.vol, &corev1alpha1.ReleaseStatement{Outcome: outcome, Settled: settled, NoClientLeft: true})
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

func (f *boundFixture) unpublish(t *testing.T, signed []*corev1alpha1.SignedStatement) error {
	t.Helper()
	_, err := f.rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.att, VolumeId: f.vol, Epoch: 1, Statements: signed})
	return err
}

// TestNoClientLeftReleases: a client that the provider saw and the host cannot name
// does not keep the attachment, neither at the next binding nor at the Unpublish,
// and nobody is blocklisted. That holds for the binding the host speaks of, not for
// a client that came with a later one.
func TestNoClientLeftReleases(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	listed := blocklistOf(t)
	seenOnce(t, rt, f.req)
	expectReason(t, f.unpublish(t, f.noneLeft(t, unsure, false)), eristatus.ReasonReleaseRequired, "Unpublish, not settled")

	// A doubt stays, whatever the host says later: only a Fence ends it.
	d := newBoundFixture(t, rt)
	releaseLater(t, rt, d.vol)
	t.Cleanup(func() { fence(t, rt, d.vol, "Manual") })
	seenOnce(t, rt, d.req)
	expectReason(t, d.unpublish(t, d.noneLeft(t, unsure, true)), eristatus.ReasonReleaseUnsure, "Unpublish, unsure")
	expectReason(t, d.unpublish(t, d.noneLeft(t, flushed, true)), eristatus.ReasonReleaseUnsure, "Unpublish, flushed after unsure")

	first := f.noneLeft(t, flushed, true)
	next := rebound(f.req)
	next.Statements = first
	seenOnce(t, rt, next)
	expectReason(t, f.unpublish(t, first), eristatus.ReasonReleaseRequired, "Unpublish with the word of the binding before")
	if err := f.unpublish(t, f.noneLeft(t, flushed, true)); err != nil {
		t.Fatal(err)
	}
	if again := blocklistOf(t); !slices.Equal(again, listed) || len(obligationsOf(t, rt, f.vol)) != 0 {
		t.Fatalf("the releases blocklisted: %v, was %v", again, listed)
	}
}

// TestNoClientLeftIsTheHostsOwn: a client on record that no session showed with the
// host's credential, or that stated another address, may run anywhere.
func TestNoClientLeftIsTheHostsOwn(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	credential := authorize(t, rt, f.req)
	c := connectAs(t, rt, credential, f.vol)
	rec, err := recordRead(rt, f.vol)
	if err != nil {
		t.Fatal(err)
	}
	const elsewhere = "198.18.0.7:0/77"
	a := rec.Attachments[f.att]
	other := &attachment{Binding: a.Binding, Addresses: a.Addresses, Clients: []string{c, elsewhere}}
	if other.saw([]string{elsewhere}); slices.Contains(other.holder(f.vol, f.att).HostClients, elsewhere) || slices.Contains(other.holder(f.vol, f.att).HostClients, c) {
		t.Fatalf("the holder %+v; want both clients to be named", other.holder(f.vol, f.att))
	}
	if other.saw([]string{c}); !slices.Contains(other.holder(f.vol, f.att).HostClients, c) || slices.Contains(other.HostClients, elsewhere) {
		t.Fatalf("a client of the host is not covered: %+v", other)
	}
}

// TestNoClientLeftEndsAFence: a Fence of a client that the host cannot name ends
// with the host's word once it is back, with no entry left.
func TestNoClientLeftEndsAFence(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	seenOnce(t, rt, f.req)
	address := addressOf(t, authorize(t, rt, f.req))
	fence(t, rt, f.vol, "Manual")
	for _, settled := range []bool{false, true} {
		if err := f.unpublish(t, f.noneLeft(t, unsure, settled)); err != nil {
			t.Fatal(err)
		}
		if on := blockedNow(t, address); on == settled {
			t.Errorf("after a word that is settled %v, %s is blocklisted %v", settled, address, on)
		}
		if left := obligationsOf(t, rt, f.vol); (len(left) == 0) != settled {
			t.Errorf("after a word that is settled %v the obligations are %+v", settled, left)
		}
	}
}
