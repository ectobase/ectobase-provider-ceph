// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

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
	expectReason(t, f.unpublish(t, f.noneLeft(t, unsure, true)), eristatus.ReasonReleaseUnsure, "Unpublish, unsure")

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

// TestNoClientLeftIsTheHostsOwn: a client seen at an address that is not the
// host's may run anywhere. So may one that no session shows with the host's
// credential.
func TestNoClientLeftIsTheHostsOwn(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	credential := authorize(t, rt, f.req)
	c := connectAs(t, rt, credential, f.vol)
	moved := proto.CloneOf(f.req)
	moved.Addresses = []string{lostAddr()}
	authorize(t, rt, moved)
	expectReason(t, f.unpublish(t, f.noneLeft(t, flushed, true)), eristatus.ReasonReleaseRequired, "Unpublish with a client at another address")
	rec, err := recordRead(rt, f.vol)
	if err != nil {
		t.Fatal(err)
	}
	a := rec.Attachments[f.att]
	if !slices.Contains(a.Clients, c) || len(a.HostClients) != 0 {
		t.Fatalf("on record are %v, the host's %v; want %s, and none of the host's", a.Clients, a.HostClients, c)
	}
	// At the host's address, but the provider only took it for the attachment's.
	other := &attachment{Binding: a.Binding, Clients: []string{c}}
	other.Binding.Networks = []string{testHostAddr + "/32"}
	if h := other.holder(f.vol, f.att); !slices.Contains(h.Clients, c) || len(h.HostClients) != 0 {
		t.Fatalf("the holder %+v; want the client to be named", h)
	}
	if other.saw([]string{c}); !slices.Equal(other.holder(f.vol, f.att).HostClients, []string{c}) {
		t.Fatalf("a client of the host is not covered: %+v", other)
	}
}

// TestNoClientLeftEndsAFence: a Fence of a client that the host cannot name ends
// with the host's word once it is back, with no entry left.
func TestNoClientLeftEndsAFence(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	clients := seenOnce(t, rt, f.req)
	fence(t, rt, f.vol, "Manual")
	for _, settled := range []bool{false, true} {
		if err := f.unpublish(t, f.noneLeft(t, unsure, settled)); err != nil {
			t.Fatal(err)
		}
		listed := listedUntil(t)
		for _, c := range clients {
			if _, on := listed[c]; on == settled {
				t.Errorf("after a word that is settled %v, %s is blocklisted %v", settled, c, on)
			}
		}
		if left := obligationsOf(t, rt, f.vol); (len(left) == 0) != settled {
			t.Errorf("after a word that is settled %v the obligations are %+v", settled, left)
		}
	}
}
