// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// A prepared delegation (core.Delegation): a Machine moves live from one cell to
// another. The record's rules are eri/subject's, and the conformance suite has them.
// These are about the cephx users that have to follow.

// crossing is a volume that a cell holds at epoch 11, and that another cell, with a
// prepared delegation from 1001 on, has a migration target of at 1002.
type crossing struct {
	rt         *Runtime
	vol        string
	from, to   *corev1alpha1.Delegation
	src, tgt   *volumeruntimev1alpha1.AuthorizeHostRequest
	credential string
}

func newCrossing(t *testing.T) *crossing {
	t.Helper()
	c := &crossing{rt: newRuntimeWith(t, testConfig(t))}
	c.vol, c.from = newDelegated(t, c.rt, "cell-"+randHex(4))
	c.src = cellHolder(t, c.rt, c.vol, c.from, 11, testHostAddr)
	c.to = newDelegation("cell-" + randHex(4))
	c.to.BaseEpoch, c.to.UpToEpoch, c.to.HandoverFromAssignmentUid = 1001, 2000, c.from.GetAssignmentUid()
	if _, err := c.rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: c.vol, Delegation: c.to}); err != nil {
		t.Fatalf("Delegate beside the active delegation: %v", err)
	}
	t.Cleanup(func() {
		_, _ = c.rt.Fence(context.Background(), wholeRange(&volumeruntimev1alpha1.FenceRequest{VolumeId: c.vol, Reason: "Manual"}, c.to))
		_, _ = c.rt.Unpublish(context.Background(), baseRelease(c.vol, c.to))
	})
	pub := cellPublish(c.vol, c.to, 1002)
	pub.Mode = target
	if _, err := c.rt.Publish(t.Context(), pub); err != nil {
		t.Fatalf("Publish of the target: %v", err)
	}
	c.tgt = cellBind(pub, testHostAddr)
	c.credential = authorize(t, c.rt, c.tgt)
	return c
}

func (c *crossing) promote(t *testing.T, rt *Runtime) error {
	t.Helper()
	_, err := rt.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{
		AttachmentId: c.tgt.GetAttachmentId(), VolumeId: c.vol, Epoch: c.tgt.GetEpoch(), Host: testHost(), BindingRevision: 1, Delegation: refOf(c.to),
	})
	return err
}

// letGo has the source's host let go of the volume.
func (c *crossing) letGo(t *testing.T) {
	t.Helper()
	said, err := letsGo(c.rt, c.src.GetAttachmentId(), c.vol)
	if err != nil {
		t.Fatal(err)
	}
	req := cellUnpublish(c.vol, c.from, c.src)
	req.Statements = said
	if _, err := c.rt.Unpublish(t.Context(), req); err != nil {
		t.Fatalf("Unpublish of the source: %v", err)
	}
}

// halfPromote lets the target's Promote die after it gave the caps, and returns the
// target's client, which writes.
func (c *crossing) halfPromote(t *testing.T) *writer {
	t.Helper()
	reset := faults.Set("rbdruntime.grant.given", func() error { return errors.New("crash") })
	err := c.promote(t, c.rt)
	reset()
	if err == nil {
		t.Fatal("the Promote passed its fault")
	}
	w := writerAs(t, c.credential, c.vol)
	if err := w.write(); err != nil {
		t.Fatalf("the half promoted target's client does not write (%v): the test shows nothing", err)
	}
	return w
}

// next is what a third cell publishes, after both delegations.
func (c *crossing) next(t *testing.T) *volumeruntimev1alpha1.AuthorizeHostRequest {
	t.Helper()
	d := newDelegation("cell-" + randHex(4))
	d.BaseEpoch, d.UpToEpoch = 2001, 3000
	delegateAs(t, c.rt, c.vol, d)
	pub := cellPublish(c.vol, d, 2002)
	if _, err := c.rt.Publish(t.Context(), pub); err != nil {
		t.Fatalf("the next cell's Publish: %v", err)
	}
	return cellBind(pub, testHostAddr)
}

// TestAMoveBetweenCells: the target of the other cell gets write access as soon as the
// source's host let go, and not before. The source's user goes after that.
func TestAMoveBetweenCells(t *testing.T) {
	c := newCrossing(t)
	listed := blocklistOf(t)
	expectReason(t, c.promote(t, c.rt), eristatus.ReasonReleaseRequired, "Promote beside the source")
	if caps := osdCaps(t, c.tgt.GetAttachmentId()); caps == "" || strings.Contains(caps, "rwx") {
		t.Fatalf("the target's caps beside the source: %q", caps)
	}
	c.letGo(t)
	if err := c.promote(t, c.rt); err != nil {
		t.Fatalf("Promote after the source's release: %v", err)
	}
	if err := writerAs(t, c.credential, c.vol).write(); err != nil {
		t.Fatalf("the promoted target's write: %v", err)
	}
	if err := c.promote(t, c.rt); err != nil {
		t.Fatalf("Promote again: %v", err)
	}
	waitNoUser(t, c.src.GetAttachmentId())
	_, err := c.rt.Publish(t.Context(), cellPublish(c.vol, c.from, 12))
	expectReason(t, err, eristatus.ReasonDelegatedToAnother, "the first cell's next Publish")
	if now := blocklistOf(t); !slices.Equal(now, listed) {
		t.Fatalf("the blocklist is %v, was %v", now, listed)
	}
}

// TestAHalfPromotedTargetOfAnotherCell: a Promote that died after it gave the caps
// leaves a target that may write, under a delegation that is still only prepared.
// Nobody writes beside it: neither the first cell, whose delegation is active, nor
// a third one once central took both back.
func TestAHalfPromotedTargetOfAnotherCell(t *testing.T) {
	t.Run("the first cell goes on once the target's host let go", func(t *testing.T) {
		c := newCrossing(t)
		c.letGo(t)
		c.halfPromote(t)
		pub := cellPublish(c.vol, c.from, 12)
		if _, err := c.rt.Publish(t.Context(), pub); err != nil {
			t.Fatal(err)
		}
		next := cellBind(pub, testHostAddr)
		_, err := c.rt.AuthorizeHost(t.Context(), next)
		expectReason(t, err, eristatus.ReasonReleaseRequired, "AuthorizeHost of the first cell's next holder")
		said, err := letsGo(c.rt, c.tgt.GetAttachmentId(), c.vol)
		if err != nil {
			t.Fatal(err)
		}
		out := cellUnpublish(c.vol, c.to, c.tgt)
		_, err = c.rt.Unpublish(t.Context(), out)
		expectReason(t, err, eristatus.ReasonReleaseRequired, "Unpublish of the target without its host's word")
		out.Statements = said
		if _, err := c.rt.Unpublish(t.Context(), out); err != nil {
			t.Fatalf("Unpublish of the target: %v", err)
		}
		authorize(t, c.rt, next)
	})
	for name, end := range map[string]func(*crossing) error{
		"central's Fence up to its base epoch": func(c *crossing) error {
			_, err := c.rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: c.vol, UpToEpoch: c.to.GetBaseEpoch(), Reason: "HostLost", EndsDelegation: endedOf(c.from)})
			return err
		},
		"the release of its base grant": func(c *crossing) error {
			_, err := c.rt.Unpublish(t.Context(), baseRelease(c.vol, c.to))
			return err
		},
	} {
		t.Run(name+" cuts it off", func(t *testing.T) {
			c := newCrossing(t)
			c.letGo(t)
			w := c.halfPromote(t)
			// It dies before it is recorded, and is repeated.
			reset := faults.Set("rbdruntime.cut.revoked", func() error { return errors.New("crash") })
			err := end(c)
			reset()
			if err == nil {
				t.Fatal("the call passed its fault")
			}
			if err := end(c); err != nil {
				t.Fatal(err)
			}
			w.expectCutOff(t, name)
			expectUseless(t, c.credential, c.vol, name)
			// Its host may never come back to say anything: the cell needs no word of it.
			// The block stays all the same, also if that host says that no client is left.
			had := len(obligationsOf(t, c.rt, c.vol))
			if had == 0 {
				t.Fatal("no obligation for the target's client")
			}
			for range 2 {
				resp, err := c.rt.Unpublish(t.Context(), cellUnpublish(c.vol, c.to, c.tgt))
				if err != nil {
					t.Fatalf("the cell's Unpublish of its target without a statement: %v", err)
				}
				if resp.GetFenced() || resp.GetExcluded() || resp.GetOutcome() != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED {
					t.Fatalf("the answer is %v", resp)
				}
			}
			c.rt.reapAll(t.Context())
			if now := len(obligationsOf(t, c.rt, c.vol)); now != had {
				t.Fatalf("%d obligations after the cell's Unpublish, %d before", now, had)
			}
			w.expectCutOff(t, "the cell's Unpublish")
			said, err := saysOf(c.rt, c.tgt.GetAttachmentId(), c.vol, &corev1alpha1.ReleaseStatement{Outcome: unsure, Settled: true, NoClientLeft: true})
			if err != nil {
				t.Fatal(err)
			}
			word := cellUnpublish(c.vol, c.to, c.tgt)
			word.Statements = said
			if _, err := c.rt.Unpublish(t.Context(), word); err != nil {
				t.Fatal(err)
			}
			if now := len(obligationsOf(t, c.rt, c.vol)); now != had {
				t.Fatalf("%d obligations after the host's word, %d before", now, had)
			}
			if _, err := c.rt.Unpublish(t.Context(), baseRelease(c.vol, c.from)); err != nil {
				t.Fatalf("the release of the first base grant: %v", err)
			}
			authorize(t, c.rt, c.next(t))
			if err := c.promote(t, c.rt); err == nil {
				t.Fatal("the late Promote passed")
			}
		})
	}
	// Nobody could write: nobody is cut off.
	t.Run("one that no Promote touched is not blocked", func(t *testing.T) {
		c := newCrossing(t)
		listed := blocklistOf(t)
		if _, err := c.rt.Unpublish(t.Context(), baseRelease(c.vol, c.to)); err != nil {
			t.Fatal(err)
		}
		if now := blocklistOf(t); !slices.Equal(now, listed) {
			t.Fatalf("the blocklist is %v, was %v", now, listed)
		}
	})
}

// TestTheEndOfAnUnknownDelegationCutsNobodyOff: central gives back a prepared delegation
// that never reached the backend. A half promoted target inside the active one, of a
// migration in the first cell, is not its concern.
func TestTheEndOfAnUnknownDelegationCutsNobodyOff(t *testing.T) {
	rt := newRuntimeWith(t, testConfig(t))
	id, d := newDelegated(t, rt, "cell-"+randHex(4))
	src := cellHolder(t, rt, id, d, 11, testHostAddr)
	pub := cellPublish(id, d, 12)
	pub.Mode = target
	if _, err := rt.Publish(t.Context(), pub); err != nil {
		t.Fatal(err)
	}
	c := &crossing{rt: rt, vol: id, from: d, to: d, src: src, tgt: cellBind(pub, testHostAddr)}
	c.credential = authorize(t, rt, c.tgt)
	c.letGo(t)
	w := c.halfPromote(t)
	unknown := newDelegation("cell-" + randHex(4))
	unknown.BaseEpoch, unknown.UpToEpoch = 1001, 2000
	if _, err := rt.Unpublish(t.Context(), baseRelease(id, unknown)); err != nil {
		t.Fatal(err)
	}
	if err := w.write(); err != nil {
		t.Fatalf("the target's write: %v", err)
	}
	if err := c.promote(t, rt); err != nil {
		t.Fatalf("its Promote again: %v", err)
	}
}

// TestATargetThatCentralsFenceEnded: central's Fence ends a target whose cell is lost and
// never releases it. Nothing of it is left for that: no user, no entry on the volume's
// record once its epoch is over, and it stands in the way of no later move.
func TestATargetThatCentralsFenceEnded(t *testing.T) {
	c := newCrossing(t)
	c.letGo(t)
	listed := blocklistOf(t)
	end := &volumeruntimev1alpha1.FenceRequest{VolumeId: c.vol, UpToEpoch: c.to.GetBaseEpoch(), Reason: "HostLost", EndsDelegation: endedOf(c.from)}
	if _, err := c.rt.Fence(t.Context(), end); err != nil {
		t.Fatal(err)
	}
	c.rt.reapAll(t.Context())
	if left := usersOf(t, c.tgt.GetAttachmentId()); len(left) > 0 {
		t.Errorf("the target still has the users %v", left)
	}
	if now := blocklistOf(t); !slices.Equal(now, listed) { // it could not write
		t.Errorf("the blocklist is %v, was %v", now, listed)
	}

	next := newDelegation("cell-" + randHex(4))
	next.BaseEpoch, next.UpToEpoch = 2001, 3000
	move := newDelegation("cell-" + randHex(4))
	move.BaseEpoch, move.UpToEpoch, move.HandoverFromAssignmentUid = 3001, 4000, next.GetAssignmentUid()
	if _, err := c.rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: c.vol, Delegation: next}); err != nil {
		t.Fatal(err)
	}
	src := cellHolder(t, c.rt, c.vol, next, 2002, testHostAddr)
	if _, err := c.rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: c.vol, Delegation: move}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = c.rt.Fence(context.Background(), wholeRange(&volumeruntimev1alpha1.FenceRequest{VolumeId: c.vol, Reason: "Manual"}, move))
		_, _ = c.rt.Unpublish(context.Background(), baseRelease(c.vol, move))
	})
	pub := cellPublish(c.vol, move, 3002)
	pub.Mode = target
	if _, err := c.rt.Publish(t.Context(), pub); err != nil {
		t.Fatalf("Publish of the next move's target: %v", err)
	}
	later := &crossing{rt: c.rt, vol: c.vol, from: next, to: move, src: src, tgt: cellBind(pub, testHostAddr)}
	authorize(t, c.rt, later.tgt)
	later.letGo(t)
	if err := later.promote(t, c.rt); err != nil {
		t.Fatalf("Promote of the next move: %v", err)
	}
	if _, err := c.rt.Unpublish(t.Context(), baseRelease(c.vol, next)); err != nil {
		t.Fatal(err)
	}
	if rec, _ := recordOf(t, c.rt, c.vol); rec.Attachments[c.tgt.GetAttachmentId()] != nil {
		t.Errorf("the volume's record still has the target: %+v", rec.Attachments[c.tgt.GetAttachmentId()])
	}
}
