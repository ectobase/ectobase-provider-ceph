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
	"time"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// The tests of a block's own end (blockend.go) name the steps as it does. The record,
// the users and the blocklist are the test cluster's. The secrets turn over, and the
// OSDs answer, as the test says. That a client which was cut off writes nothing, also
// after the end of its block, is the VM test's (nix/vmtest/block-ends.py, make test-vm-block-ends).

// scriptedCeph is ticketCeph as a test wants it.
type scriptedCeph struct {
	clusterTickets
	// lowest and highest are the numbers of the secrets.
	lowest, highest uint64
	// err is the answer to auth dump-keys, and loginErr to the login.
	err, loginErr error
	// conns are the entities that have a connection to osd.2; osdErr is what osd.1 answers.
	conns  []string
	osdErr error
	// keepsOps: osd_discard_disconnected_ops is off at osd.0.
	keepsOps bool
	// asked runs when the OSDs are asked.
	asked func()
	// askersStay: no asking user can be deleted.
	askersStay bool
	// logins are the entities that logged in; open counts those that did not close.
	logins []string
	open   int
}

func script(rt *Runtime) *scriptedCeph {
	c := &scriptedCeph{clusterTickets: clusterTickets{rt.cluster}, lowest: 4, highest: 6}
	rt.ender.ceph = c
	return c
}

func (c *scriptedCeph) turn(n uint64) { c.lowest, c.highest = c.lowest+n, c.highest+n }

func (c *scriptedCeph) ticketState() (*ticketState, error) {
	if c.err != nil {
		return nil, c.err
	}
	st, err := c.clusterTickets.ticketState()
	if err != nil {
		return nil, err
	}
	st.lowest, st.highest = c.lowest, c.highest
	return st, nil
}

func (c *scriptedCeph) osds() ([]int, error) { return []int{0, 1, 2}, nil }

func (c *scriptedCeph) deleteUser(entity string) error {
	if c.askersStay && strings.HasPrefix(entity, askerPrefix) {
		return errors.New("timed out")
	}
	return c.clusterTickets.deleteUser(entity)
}

func (c *scriptedCeph) makeAsker(entity string) (asker, error) {
	a, err := c.clusterTickets.makeAsker(entity)
	if err != nil {
		return nil, err
	}
	if c.loginErr != nil {
		a.close()
		return nil, c.loginErr
	}
	c.logins = append(c.logins, entity)
	c.open++
	return &scriptedAsker{c: c, a: a}, nil
}

// turnedOver is Ceph after every secret that there is now has gone.
type turnedOver struct{ clusterTickets }

func (c turnedOver) ticketState() (*ticketState, error) {
	st, err := c.clusterTickets.ticketState()
	if err == nil {
		st.lowest, st.highest = st.lowest+10, st.highest+10
	}
	return st, err
}

type scriptedAsker struct {
	c *scriptedCeph
	a asker
}

func (a *scriptedAsker) discards(osd int) (bool, error) { return osd != 0 || !a.c.keepsOps, nil }

func (a *scriptedAsker) connections(osd int) (map[string]bool, error) {
	seen := map[string]bool{"client.admin": true}
	switch osd {
	case 0:
		if a.c.asked != nil {
			a.c.asked()
		}
	case 1:
		return seen, a.c.osdErr
	case 2:
		for _, u := range a.c.conns {
			seen[u] = true
		}
	}
	return seen, nil
}

func (a *scriptedAsker) close() { a.a.close(); a.c.open-- }

// fencedFixture is an attachment that a Fence cut off, and its entry.
func fencedFixture(t *testing.T, rt *Runtime) (f *boundFixture, key string) {
	t.Helper()
	f = newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	authorize(t, rt, f.req)
	fence(t, rt, f.vol, "HostLost")
	return f, obligationOf(t, rt, f.vol, attachmentHolder(f.att)).Entry
}

func endBlocks(t *testing.T, rt *Runtime) map[string]int {
	t.Helper()
	held, err := rt.endBlocks(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return held
}

// expectBlocked checks that entry key is, or is not, both listed and on record, and
// that no asking user is left.
func expectBlocked(t *testing.T, rt *Runtime, key string, want bool, when string) {
	t.Helper()
	if listed := isListed(t, rt, key); listed != want {
		t.Fatalf("%s: listed = %v, want %v", when, listed, want)
	}
	if e := recorded(t, rt, key); (e != nil) != want {
		t.Fatalf("%s: on record: %+v, want %v", when, e, want)
	}
	expectNoAskers(t, rt, when)
}

func isListed(t *testing.T, rt *Runtime, key string) bool {
	t.Helper()
	all, err := rt.cluster.blocklistEntries()
	if err != nil {
		t.Error(err)
	}
	_, ok := all[key]
	return ok
}

func expectNoAskers(t *testing.T, rt *Runtime, when string) {
	t.Helper()
	if us := askersLeft(t, rt); len(us) > 0 {
		t.Fatalf("%s: the asking users %v are left", when, us)
	}
}

func askersLeft(t *testing.T, rt *Runtime) (left []string) {
	t.Helper()
	st, err := clusterTickets{rt.cluster}.ticketState()
	if err != nil {
		t.Fatal(err)
	}
	for u := range st.users {
		if strings.HasPrefix(u, askerPrefix) {
			left = append(left, u)
		}
	}
	return left
}

// noted is N of the entry's only obligation.
func noted(t *testing.T, rt *Runtime, key string) uint64 {
	t.Helper()
	e := recorded(t, rt, key)
	if e == nil || len(e.Refs) != 1 {
		t.Fatalf("entry %s: %+v, want one obligation", key, e)
	}
	for _, ref := range e.Refs {
		return ref.Secret
	}
	return 0
}

// TestABlockEndsByItself: the steps in order. The OSDs are asked only once the lowest
// secret is two above N, and the user that the Fence kept goes with the block.
func TestABlockEndsByItself(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	f, key := fencedFixture(t, rt)
	if n := noted(t, rt, key); n != 0 {
		t.Fatalf("N is %d before any pass", n)
	}
	for _, turn := range []uint64{0, 1, 2} { // The lowest is 4, 5, and 7.
		c.turn(turn)
		endBlocks(t, rt)
		expectBlocked(t, rt, key, true, fmt.Sprintf("the lowest secret is %d", c.lowest))
		if n := noted(t, rt, key); n != 6 {
			t.Fatalf("N is %d, want 6", n)
		}
	}
	if len(c.logins) != 0 {
		t.Fatalf("the pass logged in as %v before the secrets had turned over", c.logins)
	}
	if len(usersOf(t, f.att)) != 1 {
		t.Fatal("the Fence kept no user")
	}
	c.turn(1)
	endBlocks(t, rt)
	expectBlocked(t, rt, key, false, "the lowest secret is N+2")
	if us := usersOf(t, f.att); len(us) != 0 {
		t.Fatalf("the users %v outlive the block", us)
	}
	if len(c.logins) != 1 || c.open != 0 {
		t.Fatalf("logins %v, %d still open", c.logins, c.open)
	}
	o, err := rt.readFenceRecord()
	if err != nil {
		t.Fatal(err)
	}
	if last := o.Released[len(o.Released)-1]; last.Evidence != EvidenceNoTicketNoConnection || !slices.Contains(last.Removed, key) {
		t.Fatalf("the last release on record: %+v", last)
	}
}

// TestAnEndedBlockLetsItsAttachmentGo: the volume's record keeps an attachment while its
// block stands (compact). Once a pass ended the block, the next call drops it, also if
// core released the attachment only then.
func TestAnEndedBlockLetsItsAttachmentGo(t *testing.T) {
	for name, late := range map[string]bool{"released before the block went": false, "released after": true} {
		t.Run(name, func(t *testing.T) {
			rt := newRuntime(t)
			c := script(rt)
			f, key := fencedFixture(t, rt)
			if !late {
				unpublishOK(t, rt, f.att, f.vol)
			}
			for epoch := int64(2); epoch <= 4; epoch++ { // So it is not one of the last two writers.
				unpublishOK(t, rt, nextEpoch(t, rt, f.vol, epoch), f.vol)
			}
			if !slices.Contains(attachmentsOf(t, rt, f.vol), f.att) {
				t.Fatal("the attachment went before its block")
			}
			endBlocks(t, rt)
			c.turn(4)
			endBlocks(t, rt)
			expectBlocked(t, rt, key, false, "the secrets turned over")
			if late {
				unpublishOK(t, rt, f.att, f.vol)
			}
			unpublishOK(t, rt, nextEpoch(t, rt, f.vol, 5), f.vol)
			if left := attachmentsOf(t, rt, f.vol); slices.Contains(left, f.att) {
				t.Fatalf("on record are %v, with the one whose block is gone", left)
			}
		})
	}
}

// TestTheBlockOfAHalfPromotedTargetEnds: a target of another cell could write when its
// delegation ended, and neither its host nor its cell ever says a word. Its user went with
// the cut, as its Promote may still be under way. Its block ends like any other, and then
// the volume's record forgets the target.
func TestTheBlockOfAHalfPromotedTargetEnds(t *testing.T) {
	for name, end := range map[string]func(*crossing) error{
		"central's Fence": func(c *crossing) error {
			_, err := c.rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: c.vol, UpToEpoch: c.to.GetBaseEpoch(), Reason: "HostLost", EndsDelegation: endedOf(c.from)})
			return err
		},
		"the release of its base grant": func(c *crossing) error {
			_, err := c.rt.Unpublish(t.Context(), baseRelease(c.vol, c.to))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCrossing(t)
			ceph := script(c.rt)
			target := c.tgt.GetAttachmentId()
			c.letGo(t)
			w := c.halfPromote(t)
			if err := end(c); err != nil {
				t.Fatal(err)
			}
			w.expectCutOff(t, name)
			obs := obligationsOf(t, c.rt, c.vol)
			if len(obs) == 0 {
				t.Fatal("no obligation for the target's client")
			}
			endBlocks(t, c.rt)
			for _, o := range obs {
				expectBlocked(t, c.rt, o.Entry, true, "the secrets did not turn over")
			}
			if us := usersOf(t, target); len(us) != 0 {
				t.Fatalf("a late Promote may still give the users %v write access", us)
			}
			ceph.turn(4)
			endBlocks(t, c.rt)
			for _, o := range obs {
				expectBlocked(t, c.rt, o.Entry, false, "the secrets turned over")
			}
			if _, err := c.rt.Unpublish(t.Context(), baseRelease(c.vol, c.from)); err != nil {
				t.Fatal(err)
			}
			// Its epoch is over with the next writer, and the call after that drops it.
			unpublishOK(t, c.rt, nextEpoch(t, c.rt, c.vol, 2001), c.vol)
			if left := attachmentsOf(t, c.rt, c.vol); slices.Contains(left, target) {
				t.Fatalf("on record are %v, with the target whose block is gone", left)
			}
		})
	}
}

// TestWhatHoldsABlock: each cause keeps the entry and has a reason of its own. Once it
// is over, the next pass ends the block.
func TestWhatHoldsABlock(t *testing.T) {
	for name, tc := range map[string]struct {
		reason    string
		set, over func(c *scriptedCeph, user string)
	}{
		"an OSD does not answer": {HeldByOSD,
			func(c *scriptedCeph, _ string) { c.osdErr = errors.New("timed out") }, func(c *scriptedCeph, _ string) { c.osdErr = nil }},
		"a client has a connection": {HeldByConnection,
			func(c *scriptedCeph, user string) { c.conns = []string{user} }, func(c *scriptedCeph, _ string) { c.conns = nil }},
		"an OSD does what a gone client asked for": {HeldByOption,
			func(c *scriptedCeph, _ string) { c.keepsOps = true }, func(c *scriptedCeph, _ string) { c.keepsOps = false }},
		"the monitors are too old": {HeldByCeph,
			func(c *scriptedCeph, _ string) { c.err = errNoTicketState }, func(c *scriptedCeph, _ string) { c.err = nil }},
	} {
		t.Run(name, func(t *testing.T) {
			rt := newRuntime(t)
			c := script(rt)
			f, key := fencedFixture(t, rt)
			endBlocks(t, rt)
			c.turn(4)
			user := "client." + rbdconn.User(f.att, 1)
			tc.set(c, user)
			for range 2 {
				if held := endBlocks(t, rt); held[tc.reason] == 0 {
					t.Fatalf("held: %v, want %s", held, tc.reason)
				}
				expectBlocked(t, rt, key, true, name)
			}
			if len(usersOf(t, f.att)) != 1 {
				t.Fatal("the kept user is gone, and the block is not")
			}
			tc.over(c, user)
			if held := endBlocks(t, rt); held[tc.reason] != 0 {
				t.Fatalf("held after it was over: %v", held)
			}
			expectBlocked(t, rt, key, false, name+": over")
		})
	}
}

// TestARefusedLoginEndsNoBlock: a monitor that lags does not know the new user.
func TestARefusedLoginEndsNoBlock(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	_, key := fencedFixture(t, rt)
	endBlocks(t, rt)
	c.turn(4)
	c.loginErr = errors.New("permission denied")
	if held, err := rt.endBlocks(t.Context()); !errors.Is(err, c.loginErr) || held[HeldByCeph] == 0 {
		t.Fatalf("a pass whose login is refused: %v, %v", held, err)
	}
	expectBlocked(t, rt, key, true, "the login was refused")
	c.loginErr = nil
	endBlocks(t, rt)
	expectBlocked(t, rt, key, false, "the login works")
}

// TestTheSecretsWereThrownAway: the numbers begin anew, and N with them.
func TestTheSecretsWereThrownAway(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	c.lowest, c.highest = 700, 702
	_, key := fencedFixture(t, rt)
	endBlocks(t, rt)
	c.lowest, c.highest = 1, 3
	endBlocks(t, rt)
	if n := noted(t, rt, key); n != 3 {
		t.Fatalf("N is %d, want the new numbers' 3", n)
	}
	expectBlocked(t, rt, key, true, "after auth wipe-rotating-service-keys")
	c.turn(4)
	endBlocks(t, rt)
	expectBlocked(t, rt, key, false, "the new numbers are two above N")
}

// TestAUserThatCanWriteHoldsItsBlock: a Fence that died once its entry was in effect
// left the user its rights. N counts from their end only, and not from a time at
// which the user had none, if it got them back.
func TestAUserThatCanWriteHoldsItsBlock(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	authorize(t, rt, f.req)
	reset := faults.Set("rbdruntime.cut.blocked", func() error { return errors.New("died") })
	_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 1, Reason: "HostLost"})
	reset()
	if err == nil {
		t.Fatal("the Fence did not die")
	}
	key := obligationOf(t, rt, f.vol, attachmentHolder(f.att)).Entry
	if held := endBlocks(t, rt); held[HeldByUser] == 0 || noted(t, rt, key) != 0 {
		t.Fatalf("held: %v, N %d", held, noted(t, rt, key))
	}
	fence(t, rt, f.vol, "HostLost")
	endBlocks(t, rt)
	if n := noted(t, rt, key); n != c.highest {
		t.Fatalf("N is %d after the user's end, want %d", n, c.highest)
	}
	entity := "client." + rbdconn.User(f.att, 1)
	caps := osdCapsOf(t, rbdconn.User(f.att, 1))
	monCmd(t, map[string]any{"prefix": "auth caps", "entity": entity, "caps": []string{"mon", "allow r",
		"osd", fmt.Sprintf("allow rwx pool=%s namespace=%s object_prefix rbd_data.1.", rt.cfg.Pool, f.vol)}})
	c.turn(4)
	if held := endBlocks(t, rt); held[HeldByUser] == 0 || noted(t, rt, key) != 0 {
		t.Fatalf("held: %v, N %d", held, noted(t, rt, key))
	}
	expectBlocked(t, rt, key, true, "the user has its rights again")
	monCmd(t, map[string]any{"prefix": "auth caps", "entity": entity, "caps": []string{"mon", "allow r", "osd", caps}})
	endBlocks(t, rt)
	c.turn(4)
	endBlocks(t, rt)
	expectBlocked(t, rt, key, false, "the user's rights ended")
}

// TestAnEarlierUserCounts: the user of an authorized host was deleted by somebody else,
// and the host has another. The clients of both are cut off, so a connection of
// either holds the block of either.
func TestAnEarlierUserCounts(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	authorize(t, rt, f.req)
	first := "client." + rbdconn.User(f.att, 1)
	monCmd(t, map[string]any{"prefix": "auth rm", "entity": first})
	authorize(t, rt, f.req)
	fence(t, rt, f.vol, "HostLost")
	obs := obligationsOf(t, rt, f.vol)
	if len(obs) != 2 {
		t.Fatalf("obligations %+v, want one for each address", obs)
	}
	endBlocks(t, rt)
	c.turn(4)
	c.conns = []string{first}
	endBlocks(t, rt)
	for _, o := range obs {
		expectBlocked(t, rt, o.Entry, true, "a client of the earlier user is connected")
	}
	c.conns = nil
	endBlocks(t, rt)
	for _, o := range obs {
		expectBlocked(t, rt, o.Entry, false, "no client is left")
	}
}

// TestAPassThatDies: whatever step the process dies after, the block and its kept user
// end with a later pass, never the block before the user, and no asking user stays.
func TestAPassThatDies(t *testing.T) {
	for _, point := range []string{"rbdruntime.blockend.waited", "rbdruntime.blockend.login", "rbdruntime.blockend.asked",
		"rbdruntime.blockend.deleted", "rbdruntime.blockend.released", "rbdruntime.entries.removing", "rbdruntime.entries.removed"} {
		t.Run(point, func(t *testing.T) {
			rt := newRuntime(t)
			c := script(rt)
			f, key := fencedFixture(t, rt)
			endBlocks(t, rt)
			c.turn(4)
			died := errors.New("died")
			reset := faults.Set(point, func() error {
				if !isListed(t, rt, key) && len(usersOf(t, f.att)) > 0 {
					t.Error("the block is gone, and the user is not")
				}
				return died
			})
			_, err := rt.endBlocks(t.Context())
			reset()
			if !errors.Is(err, died) {
				t.Fatalf("the pass: %v", err)
			}
			next := newRuntime(t)
			script(next).turn(4)
			if _, err := next.AuditFences(t.Context()); err != nil {
				t.Fatal(err)
			}
			endBlocks(t, next)
			expectBlocked(t, next, key, false, "the next process's pass")
			if us := usersOf(t, f.att); len(us) != 0 {
				t.Fatalf("the users %v are left", us)
			}
		})
	}
}

// TestAFenceDuringAPassKeepsTheBlock: an obligation that came after the pass read the
// record has no proof, and keeps the entry.
func TestAFenceDuringAPassKeepsTheBlock(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	c := script(rt)
	f, key := fencedFixture(t, rt)
	endBlocks(t, rt)
	c.turn(4)
	addr := strings.TrimPrefix(key, "addr ")
	c.asked = func() {
		b := other.newFenceBatch(t.Context(), nil, f.vol, "Manual", 2)
		if err := errors.Join(b.add(attachmentHolder("another"), false, addr), b.establish()); err != nil {
			t.Error(err)
		}
	}
	held := endBlocks(t, rt)
	expectBlocked(t, rt, key, true, "a later obligation needs the entry")
	if o := obligationOf(t, rt, f.vol, attachmentHolder("another")); len(o.SharedWith) != 0 {
		t.Fatalf("the proven obligation stands: %+v", o)
	}
	// It names no user, so it is the operator's from now on.
	c.asked = nil
	if now := endBlocks(t, rt); now[HeldForOperator] != held[HeldForOperator]+1 {
		t.Fatalf("held for an operator: %v, before %v", now, held)
	}
	expectBlocked(t, rt, key, true, "only an operator can release it")
}

// TestTwoPassesAtOnce: a pass of another process sweeps this one's asking user after
// its login, and releases the block first. Neither harms the other.
func TestTwoPassesAtOnce(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	c, d := script(rt), script(other)
	_, key := fencedFixture(t, rt)
	endBlocks(t, rt)
	c.turn(4)
	d.turn(4)
	c.asked = func() {
		if _, err := other.endBlocks(t.Context()); err != nil {
			t.Error(err)
		}
	}
	endBlocks(t, rt)
	expectBlocked(t, rt, key, false, "two passes at once")
	if len(c.logins) != 1 || len(d.logins) != 1 || c.logins[0] == d.logins[0] {
		t.Fatalf("logins: %v and %v, want one each, by users of their own", c.logins, d.logins)
	}
}

// TestLeftoverAskers: the first pass of a process deletes the asking users of its own
// pool that a dead one left, also when nothing is due, and no other pool's.
func TestLeftoverAskers(t *testing.T) {
	rt := newRuntime(t)
	prefix, err := clusterTickets{rt.cluster}.askers()
	if err != nil {
		t.Fatal(err)
	}
	own, foreign := prefix+"dead", askerPrefix+"99999.dead"
	for _, u := range []string{own, foreign} {
		monCmd(t, map[string]any{"prefix": "auth get-or-create", "entity": u, "caps": []string{"mon", "allow r"}})
	}
	endBlocks(t, rt)
	left := askersLeft(t, rt)
	monCmd(t, map[string]any{"prefix": "auth rm", "entity": foreign})
	if !slices.Equal(left, []string{foreign}) {
		t.Fatalf("asking users left: %v, want the other pool's", left)
	}
}

// TestAnAskerThatStayedIsDeletedLater: a pass ends the last block, and cannot delete its
// asking user. The next one does, although nothing is due any more.
func TestAnAskerThatStayedIsDeletedLater(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	_, key := fencedFixture(t, rt)
	endBlocks(t, rt)
	c.turn(4)
	c.askersStay = true
	endBlocks(t, rt)
	if left := askersLeft(t, rt); len(left) != 1 || isListed(t, rt, key) {
		t.Fatalf("asking users left: %v, the block listed: %v; want one, and no block", left, isListed(t, rt, key))
	}
	c.askersStay = false
	endBlocks(t, rt)
	expectBlocked(t, rt, key, false, "a pass with nothing due")
	if len(c.logins) != 1 {
		t.Errorf("the passes logged in as %v, want one login", c.logins)
	}
}

// TestBlocksStayWithTheSwitchOff: with Config.KeepFenceBlocks no pass runs and no asking
// user is made, also for a block that is due. Without it the same block has one at once.
func TestBlocksStayWithTheSwitchOff(t *testing.T) {
	rt := newRuntime(t)
	c := script(rt)
	f, key := fencedFixture(t, rt)
	endBlocks(t, rt)
	c.turn(4) // It is due.
	rt.ender.wait = time.Millisecond

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c.asked = cancel // A pass that asks is the last one.
	rt.cfg.KeepFenceBlocks = true
	rt.endBlocksUntil(ctx)
	if ctx.Err() != nil || len(c.logins) != 0 {
		t.Fatalf("switched off, a pass logged in as %v", c.logins)
	}
	expectBlocked(t, rt, key, true, "switched off")
	if len(usersOf(t, f.att)) != 1 {
		t.Fatal("switched off, the user that the Fence kept is gone")
	}

	rt.cfg.KeepFenceBlocks = false
	rt.endBlocksUntil(ctx)
	if len(c.logins) != 1 {
		t.Fatalf("switched on, the passes logged in as %v, want one", c.logins)
	}
	expectNoAskers(t, rt, "switched on")
}

// TestAskingCeph: what a pass asks, of the test cluster itself. The OSD names the
// client of an attachment by its user, and no more once it is gone.
func TestAskingCeph(t *testing.T) {
	rt := newRuntime(t)
	c := clusterTickets{rt.cluster}
	f := newBoundFixture(t, rt)
	credential := authorize(t, rt, f.req)
	user := "client." + rbdconn.User(f.att, 1)
	st, err := c.ticketState()
	if err != nil {
		t.Fatal(err)
	}
	if st.lowest == 0 || st.highest < st.lowest || st.highest > st.lowest+2 {
		t.Fatalf("the secrets are %d to %d", st.lowest, st.highest)
	}
	if !st.mayWrite(user, rt.cfg.Pool, f.vol) || st.mayWrite(user, rt.cfg.Pool, "another") || st.mayWrite("client.none", rt.cfg.Pool, f.vol) {
		t.Fatalf("mayWrite of %q", st.users[user])
	}
	prefix, err := c.askers()
	if err != nil {
		t.Fatal(err)
	}
	a, err := c.makeAsker(prefix + "test")
	defer func() { _ = c.deleteUser(prefix + "test") }()
	if err != nil {
		t.Fatal(err)
	}
	defer a.close()
	osds, err := c.osds()
	if err != nil || len(osds) == 0 {
		t.Fatalf("osds: %v, %v", osds, err)
	}
	connected := func() bool {
		for _, osd := range osds {
			seen, err := a.connections(osd)
			if err != nil {
				t.Fatal(err)
			}
			if seen[user] {
				return true
			}
		}
		return false
	}
	if connected() {
		t.Fatal("a client that never was has a connection")
	}
	w := writerAs(t, credential, f.vol)
	if err := w.write(); err != nil {
		t.Fatal(err)
	}
	if !connected() {
		t.Fatalf("no OSD names %s, which has just written", user)
	}
	for _, osd := range osds {
		if ok, err := a.discards(osd); err != nil || !ok {
			t.Fatalf("osd_discard_disconnected_ops of osd.%d: %v, %v", osd, ok, err)
		}
	}
	if _, err := a.connections(osds[len(osds)-1] + 100); err == nil {
		t.Fatal("an OSD that does not exist answered")
	}
}

// TestWhatAnObligationWaitsFor: fence list says it.
func TestWhatAnObligationWaitsFor(t *testing.T) {
	att, st := attachmentHolder("a"), &ticketState{lowest: 17, highest: 19}
	for want, tc := range map[string]struct {
		e   fenceEntry
		ref fenceRef
		err error
	}{
		"only by fence release":                                                                       {ref: fenceRef{Holder: att}},
		"only by fence release: Ceph is older than 20.2.4":                                            {ref: fenceRef{Holder: att, Serial: 1}, err: errNoTicketState},
		"unknown: no clear answer to auth dump-keys":                                                  {ref: fenceRef{Holder: att, Serial: 1}, err: errors.New("timed out")},
		"by itself: waits for a pass (none with --end-fence-blocks=false)":                            {ref: fenceRef{Holder: att, Serial: 1, Secret: 40}},
		"by itself: secrets from 17, needs 19 (never with --end-fence-blocks=false)":                  {ref: fenceRef{Holder: att, Serial: 1, Secret: 17}},
		"by itself: due, the provider's log says what holds it (never with --end-fence-blocks=false)": {ref: fenceRef{Holder: att, Serial: 1, Secret: 15}},
	} {
		if got := tc.ref.ends(&tc.e, st, tc.err); got != want {
			t.Errorf("%+v, %v: %q, want %q", tc.ref, tc.err, got, want)
		}
	}
	if got := (&fenceRef{Holder: "host/192.0.2.1", Serial: 1}).ends(&fenceEntry{Range: true}, st, nil); got != "only by fence release" {
		t.Errorf("a range: %q", got)
	}
}

// TestAnAnswerThatLacksSomethingIsNone: only a full answer shows that a client has no
// connection. One in any of the lists counts, and also before it stated its address.
func TestAnAnswerThatLacksSomethingIsNone(t *testing.T) {
	const old = `{"peer":{"entity_name":{"type":8,"type_str":"client","id":"ecto-a.1"}}}`
	lists := []string{"connections", "anon_conns", "accepting_conns", "deleted_conns"}
	dump := func(with, without string) string {
		var s []string
		for _, l := range lists {
			switch l {
			case without:
			case with:
				c := old
				if l == "connections" {
					c = `{"addrvec":[],"async_connection":` + old + `}`
				}
				s = append(s, fmt.Sprintf("%q:[%s]", l, c))
			default:
				s = append(s, fmt.Sprintf("%q:[]", l))
			}
		}
		return `{"messenger":{` + strings.Join(s, ",") + `}}`
	}
	for _, l := range lists {
		if seen, err := parseConnections([]byte(dump(l, ""))); err != nil || !seen["client.ecto-a.1"] {
			t.Errorf("a connection in %s: %v, %v", l, seen, err)
		}
		if _, err := parseConnections([]byte(dump("", l))); err == nil {
			t.Errorf("an answer without %s counts", l)
		}
	}
	if _, err := parseConnections([]byte(strings.Replace(dump("connections", ""), "entity_name", "name", 1))); err == nil {
		t.Error("a connection without its user counts")
	}
	for _, s := range []string{`{}`, `{"data":{"secrets":[],"rotating_secrets":[]}}`, `[]`} {
		if _, err := parseTicketState([]byte(s)); err == nil {
			t.Errorf("auth dump-keys %s counts", s)
		}
	}
	// The monitors keep three secrets, one after the other.
	for ids, want := range map[string]bool{"4 5 6": true, "6 4 5": true, "": false, "6": false, "5 6": false, "4 6": false, "4 5 7": false, "4 5 5": false, "4 5 6 7": false} {
		var keys []string
		for _, id := range strings.Fields(ids) {
			keys = append(keys, `{"id":`+id+`}`)
		}
		st, err := parseTicketState([]byte(`{"data":{"secrets":[{"entity":{"type_str":"client","id":"u"},"auth":{"caps":[]}}],
			"rotating_secrets":[{"entity":{"type_str":"osd"},"secrets":{"keys":[` + strings.Join(keys, ",") + `]}}]}}`))
		if (err == nil) != want || want && (st.lowest != 4 || st.highest != 6) {
			t.Errorf("the secrets %q: %+v, %v; want them to count: %v", ids, st, err, want)
		}
	}
}

// TestRightsThatCannotBeRead: they count as the right to write. Only caps that are
// ExcludedCaps, or that are on another volume, show that a user cannot.
func TestRightsThatCannotBeRead(t *testing.T) {
	_, full := rbdconn.Caps("p", "v", ImageName, "1", rbdconn.Scope{}, false)
	_, other := rbdconn.Caps("p", "w", ImageName, "1", rbdconn.Scope{}, false)
	_, excluded := rbdconn.ExcludedCaps("p", "v", "1", rbdconn.Scope{})
	for caps, want := range map[string]bool{full: true, other: false, excluded: false, "allow *": true, "allow rwx pool=p": true} {
		if got := (&ticketState{users: map[string]string{"client.u": caps}}).mayWrite("client.u", "p", "v"); got != want {
			t.Errorf("%q: %v, want %v", caps, got, want)
		}
	}
	for name, caps := range map[string]string{
		"none":         `[]`,
		"another name": `[{"service":"osd","access_spec":"allow rwx"}]`,
		"another form": `[{"service_name":"osd","spec":"allow rwx"}]`,
	} {
		st, err := parseTicketState([]byte(`{"data":{"secrets":[{"entity":{"type_str":"client","id":"u"},"auth":{"caps":` + caps + `}}],
			"rotating_secrets":[{"entity":{"type_str":"osd"},"secrets":{"keys":[{"id":4},{"id":5},{"id":6}]}}]}}`))
		if err != nil {
			t.Fatal(err)
		}
		if !st.mayWrite("client.u", "p", "v") {
			t.Errorf("caps in the answer: %s: the user counts as one that cannot write", name)
		}
		if st.mayWrite("client.gone", "p", "v") {
			t.Error("a user that does not exist can write")
		}
	}
}
