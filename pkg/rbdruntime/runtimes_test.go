// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// Two provider processes serve one pool and one fence record at once, as with
// one process per cell. Every decision is the record's, in Ceph.

const runtimesRounds = 12

func twoRuntimes(t *testing.T) [2]*Runtime {
	t.Helper()
	return [2]*Runtime{newRuntimeWith(t, delegating(t)), newRuntimeWith(t, delegating(t))}
}

// both runs f for each of two runtimes at once.
func both(rts [2]*Runtime, f func(i int, rt *Runtime)) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, rt := range rts {
		wg.Go(func() { <-start; f(i, rt) })
	}
	close(start)
	wg.Wait()
}

// retried repeats call while it is Unavailable or Aborted, as the callers do.
func retried(ctx context.Context, call func() error) error {
	for {
		err := call()
		if c := status.Code(err); c != codes.Unavailable && c != codes.Aborted || ctx.Err() != nil {
			return err
		}
	}
}

// TestTwoRuntimesDelegateOnce: two Delegates to two cells at once: one wins, for
// both processes.
func TestTwoRuntimesDelegateOnce(t *testing.T) {
	rts := twoRuntimes(t)
	for range runtimesRounds {
		id := newReadyVolume(t, rts[0])
		var ds [2]*corev1alpha1.Delegation
		var errs [2]error
		for i := range ds {
			ds[i] = newDelegation(fmt.Sprintf("cell-%d", i))
			t.Cleanup(func() { _, _ = rts[0].Unpublish(context.Background(), baseRelease(id, ds[i])) })
		}
		both(rts, func(i int, rt *Runtime) {
			errs[i] = retried(t.Context(), func() error {
				_, err := rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: id, Delegation: ds[i]})
				return err
			})
		})
		won := slices.IndexFunc(errs[:], func(err error) bool { return err == nil })
		if won < 0 || errs[1-won] == nil {
			t.Fatalf("Delegates at once: %v and %v; want one", errs[0], errs[1])
		}
		expectReason(t, errs[1-won], eristatus.ReasonDelegatedToAnother, "the other Delegate")
		for i, rt := range rts {
			if _, err := rt.Publish(t.Context(), cellPublish(id, ds[won], 11)); err != nil {
				t.Fatalf("the winner's Publish at process %d: %v", i, err)
			}
			_, err := rt.Publish(t.Context(), cellPublish(id, ds[1-won], 11))
			expectReason(t, err, eristatus.ReasonDelegatedToAnother, "the other cell's Publish")
		}
		release := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: cellPublish(id, ds[won], 11).GetAttachmentId(), VolumeId: id, Epoch: 11, Delegation: refOf(ds[won])}
		if _, err := rts[0].Unpublish(t.Context(), release); err != nil {
			t.Fatal(err)
		}
	}
}

// TestTwoRuntimesHoldOneWriter: Publishes at two epochs of one delegation at
// once: never are two holders left that nobody released or fenced.
func TestTwoRuntimesHoldOneWriter(t *testing.T) {
	rts := twoRuntimes(t)
	for range runtimesRounds {
		id, d := newDelegated(t, rts[0], "cell-"+randHex(4))
		var errs [2]error
		both(rts, func(i int, rt *Runtime) {
			errs[i] = retried(t.Context(), func() error {
				_, err := rt.Publish(t.Context(), cellPublish(id, d, 11+int64(i)))
				return err
			})
		})
		rec, _ := recordOf(t, rts[0], id)
		if n := len(rec.Tracker.Holders); n != 1 || (errs[0] == nil) == (errs[1] == nil) {
			t.Fatalf("Publishes at two epochs at once: %v and %v, %d holders; want one of each", errs[0], errs[1], n)
		}
	}
}

// TestTwoRuntimesFenceAgainstAuthorize: one process fences the epoch that the
// other publishes and authorizes. Once the Fence answered OK, no credential of
// the epoch works, whichever way the calls crossed, and the epoch is refused.
func TestTwoRuntimesFenceAgainstAuthorize(t *testing.T) {
	rts := twoRuntimes(t)
	crossed := map[bool]int{}
	for range runtimesRounds {
		id, d := newDelegated(t, rts[0], "cell-"+randHex(4))
		pub := cellPublish(id, d, 11)
		if _, err := rts[0].Publish(t.Context(), pub); err != nil {
			t.Fatal(err)
		}
		var credential []byte
		var errs [2]error
		addr := lostAddr()
		both(rts, func(i int, rt *Runtime) {
			errs[i] = retried(t.Context(), func() error {
				if i == 0 {
					resp, err := rt.AuthorizeHost(t.Context(), cellBind(pub, testHostAddr))
					credential = resp.GetCredential()
					return err
				}
				_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Reason: "HostLost", HostAddresses: []string{addr}, Delegation: refOf(d)})
				return err
			})
		})
		if errs[1] != nil {
			t.Fatalf("the Fence: %v", errs[1])
		}
		crossed[errs[0] == nil]++
		if errs[0] != nil {
			expectReason(t, errs[0], eristatus.ReasonFenced, "AuthorizeHost beside the Fence")
		} else if credentialWorks(t, rts[0], pub.GetAttachmentId(), credential) {
			t.Fatal("a credential of the fenced epoch works")
		}
		if users := usersOf(t, pub.GetAttachmentId()); len(users) != 0 {
			t.Fatalf("users of the fenced attachment are left: %v", users)
		}
		for _, rt := range rts {
			_, err := rt.Publish(t.Context(), pub)
			expectReason(t, err, eristatus.ReasonFenced, "Publish of the fenced epoch")
			_, err = rt.AuthorizeHost(t.Context(), cellBind(pub, testHostAddr))
			expectReason(t, err, eristatus.ReasonFenced, "AuthorizeHost of the fenced epoch")
		}
		obligationOf(t, rts[0], id, "host/"+addr)
	}
	t.Logf("the grant came first in %d rounds, the Fence in %d", crossed[true], crossed[false])
}

// TestTwoRuntimesShareTheFenceRecord: Fences of many volumes from both processes
// at once, an audit after each: no obligation is lost, and every entry is listed.
func TestTwoRuntimesShareTheFenceRecord(t *testing.T) {
	rts := twoRuntimes(t)
	type fenced struct{ id, addr string }
	var all [2][]fenced
	for i := range all {
		for range 6 {
			id := newReadyVolume(t, rts[i])
			releaseLater(t, rts[i], id)
			all[i] = append(all[i], fenced{id, lostAddr()})
		}
	}
	var errs [2]error
	both(rts, func(i int, rt *Runtime) {
		for _, f := range all[i] {
			if errs[i] = retried(t.Context(), func() error {
				_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.id, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{f.addr}})
				return err
			}); errs[i] != nil {
				return
			}
			if _, errs[i] = rt.AuditFences(t.Context()); errs[i] != nil {
				return
			}
		}
	})
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("Fences at once: %v, %v", errs[0], errs[1])
	}
	listed := blocklistedRanges(t)
	seqs := map[uint64]bool{}
	for i := range all {
		for _, f := range all[i] {
			o := obligationOf(t, rts[1-i], f.id, "host/"+f.addr)
			if !o.Installed || !slices.Contains(listed, f.addr+":0/32") {
				t.Errorf("the entry of %+v is not in force", o)
			}
			if seqs[o.Seq] {
				t.Errorf("two obligations have the number %d", o.Seq)
			}
			seqs[o.Seq] = true
		}
	}
}
