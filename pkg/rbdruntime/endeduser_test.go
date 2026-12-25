// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// A user that an obligation names never gets rights again (checkNotEnded): N, once
// noted, is right only as long as that holds.

// diesEnding has a Fence up to upTo die once it ended the users, which its record does
// not say then, and a pass note N.
func diesEnding(t *testing.T, rt *Runtime, vol, att string, upTo int64) (key string) {
	t.Helper()
	reset := faults.Set("rbdruntime.cut.revoked", func() error { return errors.New("died") })
	_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: upTo, Reason: "HostLost"})
	reset()
	if err == nil {
		t.Fatal("the Fence did not die")
	}
	if !rbdconn.CapsExcluded(osdCapsOf(t, rbdconn.User(att, 1))) {
		t.Fatal("the Fence did not keep the user: the test shows nothing")
	}
	key = obligationOf(t, rt, vol, attachmentHolder(att)).Entry
	endBlocks(t, rt)
	if noted(t, rt, key) == 0 {
		t.Fatal("no N was noted: the test shows nothing")
	}
	return key
}

// expectNoRights checks that user can write nothing, or is gone.
func expectNoRights(t *testing.T, user, when string) {
	t.Helper()
	if caps := osdCapsOf(t, user); caps != "" && !rbdconn.CapsExcluded(caps) {
		t.Errorf("%s: the user that the Fence ended has %q", when, caps)
	}
}

// TestAuthorizeHostGivesAnEndedUserNothing: the host gets another user, at another
// address. The Fence that comes again ends that one too, and N of both blocks counts from then.
func TestAuthorizeHostGivesAnEndedUserNothing(t *testing.T) {
	for name, addresses := range map[string][]string{"the same host": nil, "other addresses": {"192.0.2.141"}} {
		t.Run(name, func(t *testing.T) {
			rt := newRuntime(t)
			c := script(rt) // secrets 4 to 6
			f := newBoundFixture(t, rt)
			releaseLater(t, rt, f.vol)
			before := authorize(t, rt, f.req)
			key := diesEnding(t, rt, f.vol, f.att, 1)
			c.turn(3) // 7 to 9
			f.req.Addresses = append(f.req.Addresses, addresses...)
			after := authorize(t, rt, f.req) // its tickets are sealed with 8 or 9
			expectNoRights(t, rbdconn.User(f.att, 1), "after AuthorizeHost")
			if addressOf(t, after) == addressOf(t, before) {
				t.Error("the new credential has the address that is blocked")
			}
			if err := writerAs(t, after, f.vol).write(); err != nil {
				t.Errorf("the host cannot write with its new credential: %v", err)
			}
			fence(t, rt, f.vol, "HostLost")
			endBlocks(t, rt)
			obs := obligationsOf(t, rt, f.vol)
			if len(obs) != 2 {
				t.Fatalf("obligations %+v, want one for each address", obs)
			}
			for _, o := range obs {
				if n := noted(t, rt, o.Entry); n != 9 {
					t.Errorf("N of %s is %d, want 9", o.Entry, n)
				}
			}
			c.turn(1) // 8 to 10: every OSD still has 9
			endBlocks(t, rt)
			expectBlocked(t, rt, key, true, "the OSDs have 9 still")
			c.turn(3)
			endBlocks(t, rt)
			for _, o := range obs {
				expectBlocked(t, rt, o.Entry, false, "the secrets turned over")
			}
		})
	}
}

// TestARefusedGrantGaveAnEndedUserNothing: the grant is refused after it was given.
// What it takes back then is not the right to write of a user that a Fence ended.
func TestARefusedGrantGaveAnEndedUserNothing(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	authorize(t, rt, f.req)
	key := diesEnding(t, rt, f.vol, f.att, 1)
	c.turn(3)
	given, over := false, func() {}
	reset := faults.Set("rbdruntime.grant.given", func() error {
		given = true
		expectNoRights(t, rbdconn.User(f.att, 1), "a grant is given")
		over = openIncident(rt)(t, "Provider", f.vol, nil)
		return nil
	})
	_, err := rt.AuthorizeHost(t.Context(), f.req)
	reset()
	over()
	expectReason(t, err, eristatus.ReasonIntegrityIncident, "AuthorizeHost during whose grant an incident was recorded")
	if !given {
		t.Fatal("no grant was given: the test shows nothing")
	}
	if us := usersOf(t, f.att); len(us) != 0 {
		t.Errorf("the users %v are left of the refused grant", us)
	}
	c.turn(1)
	endBlocks(t, rt)
	expectBlocked(t, rt, key, false, "the user never had rights after N")
}

// TestPromoteGivesAnEndedUserNothing: Unavailable, so core asks again, and neither gives
// the target up nor takes another. Nothing of the call stays on record, and the Fence that
// comes again keeps the user for its host.
func TestPromoteGivesAnEndedUserNothing(t *testing.T) {
	f := newHandoverFixture(t)
	c := script(f.rt)
	releaseLater(t, f.rt, f.vol)
	if _, err := f.letGo(t, f.rt); err != nil {
		t.Fatal(err)
	}
	key := diesEnding(t, f.rt, f.vol, f.tgt, 2)
	n := noted(t, f.rt, key)
	c.turn(3)
	for range 2 {
		if err := f.promote(t, f.rt); status.Code(err) != codes.Unavailable {
			t.Fatalf("Promote of a target that a Fence began to cut off: %v, want Unavailable", err)
		}
		expectNoRights(t, rbdconn.User(f.tgt, 1), "after Promote")
		if rec, _ := recordOf(t, f.rt, f.vol); rec.Attachments[f.tgt].UpgradeBegun || rec.Attachments[f.tgt].RaisePending {
			t.Fatalf("on record is a Promote that gave nothing: %+v", rec.Attachments[f.tgt])
		}
	}
	if _, err := f.rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 2, Reason: "HostLost"}); err != nil {
		t.Fatal(err)
	}
	expectReason(t, f.promote(t, f.rt), eristatus.ReasonFenced, "Promote after the Fence")
	if us := usersOf(t, f.tgt); len(us) != 1 {
		t.Errorf("the target's users after the Fence: %v, want the kept one", us)
	}
	if now := noted(t, f.rt, key); now != n {
		t.Errorf("N went from %d to %d", n, now)
	}
	endBlocks(t, f.rt)
	expectBlocked(t, f.rt, key, true, "the lowest secret is one above N")
	c.turn(1)
	endBlocks(t, f.rt)
	expectBlocked(t, f.rt, key, false, "the user never had rights after N")
}

// TestAGrantThatLostTheLockIsRefusedItsMark: a Fence took the lock and ended the user after
// the grant had read the record. The grant's next write is RaisePending, and Ceph refuses it:
// the grant does not get as far as the look for an obligation.
func TestAGrantThatLostTheLockIsRefusedItsMark(t *testing.T) {
	// refused checks what became of the grant: err is its answer.
	refused := func(t *testing.T, rt *Runtime, vol, att string, err error) {
		t.Helper()
		if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "the lock was lost") {
			t.Errorf("the grant that lost its lock: %v, want that its write is refused", err)
		}
		rec, _ := recordOf(t, rt, vol)
		if a := rec.Attachments[att]; !a.Cut || a.RaisePending || a.UpgradeBegun {
			t.Errorf("on record is %+v, want what the Fence wrote", a)
		}
		expectNoRights(t, rbdconn.User(att, 1), "after the grant")
	}
	t.Run("AuthorizeHost", func(t *testing.T) {
		rt, second := newRuntime(t), newRuntime(t)
		f := newBoundFixture(t, rt)
		releaseLater(t, rt, f.vol)
		authorize(t, rt, f.req)
		reset := faults.Set("rbdruntime.authorize.read", func() error {
			breakVolumeLock(t, rt, f.vol)
			fence(t, second, f.vol, "HostLost")
			return nil
		})
		_, err := rt.AuthorizeHost(t.Context(), f.req)
		reset()
		refused(t, rt, f.vol, f.att, err)
	})
	t.Run("Promote", func(t *testing.T) {
		f, second := newHandoverFixture(t), newRuntime(t)
		releaseLater(t, f.rt, f.vol)
		if _, err := f.letGo(t, f.rt); err != nil {
			t.Fatal(err)
		}
		f.rt.beforeGrant = func() error {
			breakVolumeLock(t, f.rt, f.vol)
			_, err := second.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 2, Reason: "HostLost"})
			return err
		}
		err := f.promote(t, f.rt)
		f.rt.beforeGrant = nil
		refused(t, f.rt, f.vol, f.tgt, err)
	})
}

// TestAFenceThatLostTheLockEndsNoUser: a call that gives a user more caps took the lock
// meanwhile, and found no obligation yet. The Fence does not know of it, so it must not keep
// the user: the caps would come after the user's end.
func TestAFenceThatLostTheLockEndsNoUser(t *testing.T) {
	rt, second := newRuntime(t), newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	authorize(t, rt, f.req)
	user := rbdconn.User(f.att, 1)
	asked, fenced, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	second.granting = func() {
		second.granting = nil
		close(asked)
		<-fenced
	}
	reset := faults.Set("rbdruntime.cut.read", func() error {
		breakVolumeLock(t, rt, f.vol)
		moved := proto.CloneOf(f.req)
		moved.Addresses = append(moved.Addresses, "192.0.2.141")
		go func() {
			_, err := second.AuthorizeHost(t.Context(), moved)
			done <- err
		}()
		select {
		case <-asked:
		case err := <-done:
			t.Errorf("AuthorizeHost gave no caps (%v): the test shows nothing", err)
		}
		return nil
	})
	_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 1, Reason: "HostLost"})
	reset()
	if status.Code(err) != codes.Unavailable {
		t.Errorf("the Fence that lost its lock: %v, want Unavailable", err)
	}
	if rbdconn.CapsExcluded(osdCapsOf(t, user)) {
		t.Error("the Fence kept the user, and a call may still give it more caps")
	}
	close(fenced)
	if second.granting != nil {
		t.Fatal("no other call took the lock: the test shows nothing")
	}
	if err := <-done; err != nil {
		t.Logf("the call that was under way: %v", err)
	}
	fence(t, rt, f.vol, "HostLost")
	expectNoRights(t, user, "after the Fence")
}
