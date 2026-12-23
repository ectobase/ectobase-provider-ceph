// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// targetFixture is a migration target staged on a fake kernel, whose user
// has read-only caps until the test grants it write (the backend's
// Promote).
type targetFixture struct {
	k   *fakeKernel
	dir string
	n   *Plugin
	req *volumepluginv1alpha1.StageRequest
}

func newTargetFixture(t *testing.T) *targetFixture {
	t.Helper()
	k := newFakeKernel(t)
	k.exclusive = true
	f := &targetFixture{k: k, dir: t.TempDir()}
	f.n = fakePlugin(t, f.dir, k)
	f.req = fakeReq(newID("vol"), newID("att"), 2, target)
	k.readOnlyCaps[rbdconn.User(f.req.GetAttachmentId(), 1)] = true
	return f
}

func (f *targetFixture) att() string  { return f.req.GetAttachmentId() }
func (f *targetFixture) name() string { return dmName(f.att()) }

// restart is the agent restarted on the same state directory and kernel.
func (f *targetFixture) restart(t *testing.T) {
	t.Helper()
	f.n = fakePlugin(t, f.dir, f.k)
}

func (f *targetFixture) stage(t *testing.T) string {
	t.Helper()
	resp, err := f.n.Stage(t.Context(), f.req)
	if err != nil {
		t.Fatalf("Stage: %v", err)
	}
	return device(t, resp)
}

func (f *targetFixture) promote(t *testing.T) error {
	t.Helper()
	_, err := f.n.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: f.req.GetEpoch()})
	return err
}

// grant is the backend's Promote, as the kernel sees it: the user may
// write.
func (f *targetFixture) grant() { delete(f.k.readOnlyCaps, rbdconn.User(f.att(), 1)) }

// mappings returns the user's mappings: read-only ones, read-write ones.
func (f *targetFixture) mappings(t *testing.T) (ro, rw []mapping) {
	t.Helper()
	ms, err := f.k.Mappings()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range ms {
		if m.User != rbdconn.User(f.att(), 1) {
			continue
		}
		if m.ReadOnly {
			ro = append(ro, m)
		} else {
			rw = append(rw, m)
		}
	}
	return ro, rw
}

// liveOver checks that the dm device runs, not suspended, on a linear
// table over m.
func (f *targetFixture) liveOver(t *testing.T, m mapping) {
	t.Helper()
	d, ok := f.k.dm.state(f.name())
	if !ok {
		t.Fatal("no dm device")
	}
	if d.suspended || d.live == nil || *d.live != linearOver(m.Dev, fakeSize/512) || d.uuid != dmUUID(f.att()) {
		t.Fatalf("dm device: suspended %v, live %v, uuid %s; want running over %d:%d", d.suspended, d.live, d.uuid, m.Dev>>8, m.Dev&0xff)
	}
}

// TestStageTargetReadOnly: a read-write migration target is staged as a
// read-only mapping (no lock: another client's exclusive mapping stays)
// under a dm device with a read-write linear table, its node the
// block_path; its key held for the Promote. A repeated Stage changes
// nothing.
func TestStageTargetReadOnly(t *testing.T) {
	f := newTargetFixture(t)
	// The source, elsewhere on the kernel, holds the image exclusively.
	src := fakeReq(f.req.GetVolumeId(), newID("src"), 1, active)
	if _, err := fakePlugin(t, t.TempDir(), f.k).Stage(t.Context(), src); err != nil {
		t.Fatal(err)
	}
	path := f.stage(t)
	if path != f.k.dm.Path(f.name()) {
		t.Fatalf("block_path %s, want the dm node %s", path, f.k.dm.Path(f.name()))
	}
	ro, rw := f.mappings(t)
	if len(ro) != 1 || len(rw) != 0 {
		t.Fatalf("the target maps %d read-only and %d read-write", len(ro), len(rw))
	}
	f.liveOver(t, ro[0])
	if f.k.heldCount() != 1 {
		t.Fatalf("%d held keys, want the target's", f.k.heldCount())
	}
	calls := f.k.mapCalls
	if again := f.stage(t); again != path || f.k.mapCalls != calls {
		t.Fatalf("the repeated Stage: %s, %d maps", again, f.k.mapCalls-calls)
	}
}

// TestPromoteTargetWaitsForTheBackend: before the backend handed the
// volume over, the target's Promote fails Unavailable (its user may not
// write; or the source holds the lock) and leaves the staging as it was.
// After it, the dm device runs over an exclusive read-write mapping, the
// read-only one and the held key are gone; Promote and Stage again are
// no-ops.
func TestPromoteTargetWaitsForTheBackend(t *testing.T) {
	f := newTargetFixture(t)
	path := f.stage(t)
	ro, _ := f.mappings(t)
	if err := f.promote(t); status.Code(err) != codes.Unavailable {
		t.Fatalf("Promote with read-only caps: %v, want Unavailable", err)
	}
	f.liveOver(t, ro[0])

	// The caps upgraded, but another client still holds the lock.
	f.grant()
	other := fakePlugin(t, t.TempDir(), f.k)
	src := fakeReq(f.req.GetVolumeId(), newID("src"), 1, active)
	if _, err := other.Stage(t.Context(), src); err != nil {
		t.Fatal(err)
	}
	if err := f.promote(t); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "exclusive lock") {
		t.Fatalf("Promote while another client holds the lock: %v, want Unavailable", err)
	}
	f.liveOver(t, ro[0])
	if _, err := other.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: src.GetAttachmentId(), VolumeId: src.GetVolumeId(), Epoch: 1}); err != nil {
		t.Fatal(err)
	}

	if err := f.promote(t); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	ro2, rw := f.mappings(t)
	if len(ro2) != 0 || len(rw) != 1 || !rw[0].Exclusive {
		t.Fatalf("after Promote: %d read-only and %v read-write mappings", len(ro2), rw)
	}
	f.liveOver(t, rw[0])
	if f.k.heldCount() != 0 {
		t.Fatal("the held key stayed after the Promote")
	}
	calls := len(f.k.dm.calls)
	if err := f.promote(t); err != nil {
		t.Fatalf("Promote again: %v", err)
	}
	f.req.Mode = active
	if again := f.stage(t); again != path {
		t.Fatalf("Stage of the promoted holder as ACTIVE: %s, want %s", again, path)
	}
	if n := len(f.k.dm.calls) - calls; n != 0 {
		t.Fatalf("Promote and Stage again made %d dm calls: %v", n, f.k.dm.calls[calls:])
	}
}

// TestPromoteTargetAfterACrash: an agent that dies at any point of the
// Promote (a fault there, then a new agent on the same state and kernel)
// finishes it with the next Promote; every resume is onto the read-write
// mapping's table.
func TestPromoteTargetAfterACrash(t *testing.T) {
	for _, point := range []string{"mapped", "suspended", "loaded", "resumed", "unmapped"} {
		t.Run(point, func(t *testing.T) {
			f := newTargetFixture(t)
			f.stage(t)
			f.grant()
			reset := faults.Set("krbdplugin.promote."+point, func() error { return errCrash })
			if err := f.promote(t); err == nil {
				t.Fatal("Promote passed its fault")
			}
			reset()
			f.restart(t)
			if err := f.promote(t); err != nil {
				t.Fatalf("Promote after the crash: %v", err)
			}
			ro, rw := f.mappings(t)
			if len(ro) != 0 || len(rw) != 1 {
				t.Fatalf("%d read-only and %d read-write mappings", len(ro), len(rw))
			}
			f.liveOver(t, rw[0])
			f.checkResumes(t, rw[0])
		})
	}
}

// checkResumes checks that, after the dm device first ran on the staged
// table, every resume that swapped a table in swapped in the read-write
// mapping's.
func (f *targetFixture) checkResumes(t *testing.T, rw mapping) {
	t.Helper()
	var loads []string
	for _, c := range f.k.dm.calls {
		if strings.HasPrefix(c, "load") {
			loads = append(loads, c)
		}
	}
	// The staged table, then only linear loads of the swap.
	if len(loads) < 2 || slices.ContainsFunc(loads, func(c string) bool { return !strings.HasPrefix(c, "load linear") }) {
		t.Fatalf("dm loads %v", loads)
	}
}

// TestPromoteTargetNeverResumesOntoAnotherDevice: a crash left the dm
// device suspended with another table loaded (not the read-write
// mapping's); the Promote clears it and loads the right one before it
// resumes. A live table over something else than the staged read-only
// mapping is never swapped out: the Promote refuses, the device left as
// it is.
func TestPromoteTargetNeverResumesOntoAnotherDevice(t *testing.T) {
	f := newTargetFixture(t)
	f.stage(t)
	f.grant()
	reset := faults.Set("krbdplugin.promote.suspended", func() error { return errCrash })
	if err := f.promote(t); err == nil {
		t.Fatal("Promote passed its fault")
	}
	reset()
	bogus := linearOver(9<<8, fakeSize/512)
	if err := f.k.dm.Load(f.name(), bogus); err != nil {
		t.Fatal(err)
	}
	f.restart(t)
	if err := f.promote(t); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	_, rw := f.mappings(t)
	f.liveOver(t, rw[0])

	// Another target, whose live table is replaced behind the agent's back.
	g := newTargetFixture(t)
	g.stage(t)
	g.grant()
	if err := g.k.dm.Load(g.name(), bogus); err != nil {
		t.Fatal(err)
	}
	if err := g.k.dm.Resume(g.name()); err != nil {
		t.Fatal(err)
	}
	calls := len(g.k.dm.calls)
	if err := g.promote(t); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Promote over a foreign live table: %v, want FailedPrecondition", err)
	}
	for _, c := range g.k.dm.calls[calls:] {
		if strings.HasPrefix(c, "suspend") || strings.HasPrefix(c, "resume") || strings.HasPrefix(c, "load") {
			t.Fatalf("Promote touched the foreign table: %v", g.k.dm.calls[calls:])
		}
	}
}

// TestUnstageTargetBeforeTheHandoff: aborting a migration before its
// handoff retires the target: an error table, its read-only mapping
// unmapped, the dm device and the held key gone; the released record
// names the unmapped client.
func TestUnstageTargetBeforeTheHandoff(t *testing.T) {
	f := newTargetFixture(t)
	f.stage(t)
	ro, _ := f.mappings(t)
	if _, err := f.n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.k.dm.state(f.name()); ok || f.k.count() != 0 || f.k.heldCount() != 0 {
		t.Fatalf("after the Unstage: dm device %v, %d mappings, %d held keys", ok, f.k.count(), f.k.heldCount())
	}
	if !slices.Contains(f.k.dm.calls, "load error "+f.name()) {
		t.Fatalf("no error table before the unmap: %v", f.k.dm.calls)
	}
	if r := f.n.released[f.att()]; !slices.Equal(r.Unmapped, []string{ro[0].ClientAddr}) || r.At == nil {
		t.Fatalf("released %+v, want the evidence of %s", r, ro[0].ClientAddr)
	}
}

// TestRetireAPromotedTargetStillOpen: the source of the next hop is a
// promoted target whose hypervisor has not closed its device yet. Its
// Unstage loads an error table (the hypervisor gets errors, the mapping
// is let go), unmaps, and removes the device once closed (deferred);
// the unmapped client is the evidence.
func TestRetireAPromotedTargetStillOpen(t *testing.T) {
	f := newTargetFixture(t)
	f.stage(t)
	f.grant()
	ro, _ := f.mappings(t)
	if err := f.promote(t); err != nil {
		t.Fatal(err)
	}
	_, rw := f.mappings(t)
	f.k.dm.setOpen(f.name(), true)
	if _, err := f.n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	d, ok := f.k.dm.state(f.name())
	if !ok || d.live == nil || d.live.Type != "error" || !d.deferredRemoval {
		t.Fatalf("the open dm device: %+v (exists %v), want an error table and a deferred removal", d, ok)
	}
	if f.k.count() != 0 {
		t.Fatal("a mapping stayed")
	}
	if r := f.n.released[f.att()]; !slices.Equal(r.Unmapped, []string{ro[0].ClientAddr, rw[0].ClientAddr}) {
		t.Fatalf("released %+v, want the evidence of %s and %s", r, ro[0].ClientAddr, rw[0].ClientAddr)
	}
	f.k.dm.setOpen(f.name(), false)
	if _, ok := f.k.dm.state(f.name()); ok {
		t.Fatal("the dm device stayed after its close")
	}
}

// TestStageExclusiveConflict: a read-write Stage of an image another
// client maps read-write (exclusive) is CONFLICT, mapped once: reported,
// not retried into a fight for the lock.
func TestStageExclusiveConflict(t *testing.T) {
	k := newFakeKernel(t)
	k.exclusive = true
	vol := newID("vol")
	if _, err := fakePlugin(t, t.TempDir(), k).Stage(t.Context(), fakeReq(vol, newID("a"), 1, active)); err != nil {
		t.Fatal(err)
	}
	calls := k.mapCalls
	_, err := fakePlugin(t, t.TempDir(), k).Stage(t.Context(), fakeReq(vol, newID("b"), 2, active))
	if eristatus.Reason(err) != eristatus.ReasonConflict || !strings.Contains(err.Error(), "exclusive lock") {
		t.Fatalf("a second read-write Stage: %v, want CONFLICT", err)
	}
	if k.mapCalls-calls != 1 {
		t.Fatalf("%d maps, want one", k.mapCalls-calls)
	}
}

// TestUnstagePlainRecordsEvidence: a plain staging's Unstage records the
// client it unmapped.
func TestUnstagePlainRecordsEvidence(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	ms, _ := k.Mappings()
	if _, err := n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	if r := n.released[req.GetAttachmentId()]; len(ms) != 1 || !slices.Equal(r.Unmapped, []string{ms[0].ClientAddr}) {
		t.Fatalf("released %+v", r)
	}
}

// TestRestartDropsStrayHeldKeys: a restarted agent keeps the held key of
// a target it has not promoted, and drops one of no staging; another
// state directory's keys are left alone.
func TestRestartDropsStrayHeldKeys(t *testing.T) {
	f := newTargetFixture(t)
	f.stage(t)
	stray := f.n.heldKey("gone")
	foreign := heldKeyPrefix + "00000000:other"
	for _, d := range []string{stray, foreign} {
		if err := f.k.HoldKey(d, fakeKey()); err != nil {
			t.Fatal(err)
		}
	}
	f.restart(t)
	held, _ := f.k.HeldKeys()
	if !slices.Equal(held, slices.Sorted(slices.Values([]string{foreign, f.n.heldKey(f.att())}))) {
		t.Fatalf("held keys after the restart: %v", held)
	}
}

// TestPromoteTargetStaleIsRefusedFirst: a Promote of a superseded target
// maps nothing.
func TestPromoteTargetStaleIsRefusedFirst(t *testing.T) {
	f := newTargetFixture(t)
	f.stage(t)
	f.grant()
	// A newer holder on this host: the target at 2 is stale.
	if err := f.n.update(func() { _ = f.n.tracker.Acquire(f.req.GetVolumeId(), "newer", 3, subject.Active) }); err != nil {
		t.Fatal(err)
	}
	calls := f.k.mapCalls
	if err := f.promote(t); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("Promote of the superseded target: %v, want STALE_EPOCH", err)
	}
	if f.k.mapCalls != calls {
		t.Fatal("the stale Promote mapped")
	}
}

// TestPromoteTargetWithAReissuedCredential: a credential issued anew for a
// staged target (another cephx user) leaves the read-only mapping and its
// device as they are; the Promote maps read-write as the new user, also
// from a restarted agent, and Unstage removes every mapping.
func TestPromoteTargetWithAReissuedCredential(t *testing.T) {
	f := newTargetFixture(t)
	dev := f.stage(t)
	conn, err := rbdconn.Parse(f.req.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	conn.User, conn.Key = rbdconn.User(f.att(), 2), fakeKey()
	f.k.readOnlyCaps[conn.User] = true
	f.req.Connection = conn.Proto()
	if again := f.stage(t); again != dev {
		t.Fatalf("the device moved: %s, was %s", again, dev)
	}
	ms, _ := f.k.Mappings()
	if len(ms) != 1 || ms[0].User != rbdconn.User(f.att(), 1) {
		t.Fatalf("mappings %+v, want the first user's read-only one", ms)
	}
	f.restart(t)
	delete(f.k.readOnlyCaps, conn.User)
	if err := f.promote(t); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	ms, _ = f.k.Mappings()
	if len(ms) != 1 || ms[0].User != conn.User || ms[0].ReadOnly {
		t.Fatalf("mappings after the Promote %+v, want the new user's read-write one", ms)
	}
	f.liveOver(t, ms[0])
	if _, err := f.n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	if ms, _ = f.k.Mappings(); len(ms) != 0 {
		t.Fatalf("mappings after the Unstage: %+v", ms)
	}
}
