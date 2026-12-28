// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

const (
	flushed     = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	neverStaged = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED
	unsure      = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
)

func (k *fakeKernel) setProbeErr(err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.probeErr = err
}

func (k *fakeKernel) refuse(id int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.refused[id] = true
}

// testBoot is this machine's boot, and a fake kernel's first.
var testBoot = func() string {
	id, _, _ := strings.Cut(eritest.Incarnation("h").GetGeneration(), ".")
	return id
}()

// testHost is a host with a certificate of its cell for its plugin.
type testHost struct {
	incarnation *corev1alpha1.HostIncarnation
	cell        *eritest.Cell
	dir         string

	certFile, keyFile string
}

func newTestHost(t testing.TB) *testHost {
	t.Helper()
	h := &testHost{incarnation: eritest.Incarnation("h"), cell: eritest.NewCell(t), dir: t.TempDir()}
	h.issue(t)
	return h
}

// issue gives the host a new certificate.
func (h *testHost) issue(t testing.TB) {
	t.Helper()
	h.certFile, h.keyFile = h.cell.IssuePlugin(t, h.incarnation.GetName(), h.dir)
}

// plugin is the host's Plugin on a fake kernel.
func (h *testHost) plugin(t testing.TB, dir string, k *fakeKernel) *Plugin {
	t.Helper()
	n, err := New(Options{StateDir: dir, RunDir: runDir(dir), Log: slog.New(slog.DiscardHandler), CertFile: h.certFile, KeyFile: h.keyFile, kernel: k, sys: k.sys(), dm: k.dm, bootID: k.bootID, busyGrace: fakeBusyGrace, drainTimeout: 2 * fakeBusyGrace})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.background.Wait)
	return n
}

// unstageFixture is an attachment staged read-write on a host.
type unstageFixture struct {
	k    *fakeKernel
	host *testHost
	dir  string
	n    *Plugin
	req  *volumepluginv1alpha1.StageRequest
	dev  string
}

func newUnstageFixture(t *testing.T) *unstageFixture {
	t.Helper()
	f := &unstageFixture{k: newFakeKernel(t), host: newTestHost(t), dir: t.TempDir(), req: fakeReq(newID("vol"), newID("att"), 1, active)}
	f.req.Host = proto.CloneOf(f.host.incarnation)
	f.restart(t)
	resp, err := f.n.Stage(t.Context(), f.req)
	if err != nil {
		t.Fatal(err)
	}
	f.dev = device(t, resp)
	return f
}

func (f *unstageFixture) restart(t *testing.T) {
	t.Helper()
	f.n = f.host.plugin(t, f.dir, f.k)
}

func (f *unstageFixture) att() string { return f.req.GetAttachmentId() }

func (f *unstageFixture) unstage(t *testing.T) (*corev1alpha1.SignedStatement, error) {
	t.Helper()
	// A cleanup calls it too, when the test's own context is over.
	resp, err := f.n.Unstage(context.WithoutCancel(t.Context()), &volumepluginv1alpha1.UnstageRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: f.req.GetEpoch(), Host: f.host.incarnation, BindingRevision: 1})
	return resp.GetStatement(), err
}

// says unstages, and checks what the statement says.
func (f *unstageFixture) says(t *testing.T, outcome corev1alpha1.ReleaseOutcome, settled bool, clients []string, when string) *corev1alpha1.ReleaseStatement {
	t.Helper()
	signed, err := f.unstage(t)
	if err != nil {
		t.Fatalf("Unstage %s: %v", when, err)
	}
	st, err := statement.Verify(signed, f.host.cell.Roots, time.Now(), statement.Holder{VolumeID: f.req.GetVolumeId(), AttachmentID: f.att(), Epoch: f.req.GetEpoch(),
		BindingRevision: 1, HostName: f.host.incarnation.GetName(), HostUID: f.host.incarnation.GetUid(), Clients: clients})
	if err != nil {
		t.Fatalf("the statement of an Unstage %s: %v", when, err)
	}
	if st.GetOutcome() != outcome || st.GetSettled() != settled || !slices.Equal(st.GetClients(), clients) {
		t.Fatalf("Unstage %s says %v, settled %v, of %v; want %v, %v, %v", when, st.GetOutcome(), st.GetSettled(), st.GetClients(), outcome, settled, clients)
	}
	return st
}

func (f *unstageFixture) ready(t *testing.T, want bool, when string) {
	t.Helper()
	if p, err := f.n.identity().Probe(t.Context(), &identityv1alpha1.ProbeRequest{}); err != nil || p.GetReady() != want {
		t.Fatalf("%s: the plugin is ready: %v, %v, want %v", when, p.GetReady(), err, want)
	}
}

func (f *unstageFixture) unavailable(t *testing.T, when string) {
	t.Helper()
	if signed, err := f.unstage(t); status.Code(err) != codes.Unavailable || signed != nil {
		t.Fatalf("Unstage %s: %v, %v; want Unavailable", when, signed, err)
	}
}

func (f *unstageFixture) clients(t *testing.T) []string {
	t.Helper()
	ms, err := f.n.mappingsOf(f.att())
	if err != nil {
		t.Fatal(err)
	}
	r := &record{}
	r.addClients(ms)
	return r.Clients
}

// TestUnstageOrder: the end is on record before the flush, the outcome after the
// requests are drained and before the device goes; it is signed last.
func TestUnstageOrder(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	saved := func() *record {
		st, err := loadState(f.dir, f.n.bootID, false)
		if err != nil {
			t.Error(err)
			return &record{}
		}
		return st.Records[f.att()]
	}
	var points []string
	check := func(point string, ok func() bool) {
		t.Cleanup(faults.Set("krbdplugin.unstage."+point, func() error {
			points = append(points, point)
			if !ok() {
				t.Errorf("at %s: record %+v, dm calls %v, %d flushes", point, saved(), f.k.dm.calls, f.k.flushes)
			}
			return nil
		}))
	}
	check("started", func() bool {
		r := saved()
		return r.Ended && r.Flush == flushStarted && !r.Drained && f.k.flushes == 0 && f.k.count() == 1
	})
	check("suspended", func() bool {
		d, ok := f.k.dm.state(dmName(f.att()))
		return ok && d.suspended && f.k.flushes == 1 && !saved().Drained
	})
	check("removed", func() bool {
		_, ok := f.k.dm.state(dmName(f.att()))
		return !ok && saved().Drained && f.k.count() == 1
	})
	f.says(t, flushed, true, clients, "")
	if !slices.Equal(points, []string{"started", "suspended", "removed"}) || f.k.count() != 0 {
		t.Fatalf("passed %v, %d mappings left", points, f.k.count())
	}
	if _, err := f.n.Stage(t.Context(), f.req); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Stage after the Unstage: %v, want CONFLICT", err)
	}
}

// TestAFailedReadKeepsTheDevice: a read that fails while Ceph does not say that
// the client is blocklisted (a bad object, no memory) costs nothing: the device
// stays, and its writes are flushed once it can be read.
func TestAFailedReadKeepsTheDevice(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	f.k.setProbeErr(syscall.EIO)
	for range 2 {
		f.unavailable(t, "while the read fails")
		if f.k.flushes != 0 || f.k.count() != 1 {
			t.Fatalf("%d flushes, %d mappings; want the device as it was", f.k.flushes, f.k.count())
		}
		f.restart(t)
	}
	f.k.setProbeErr(nil)
	f.says(t, flushed, true, clients, "once it can be read")
}

// TestUnstageAfterACrash: a plugin that dies on the way finishes after its
// restart, with what is known: UNSURE if it died before the outcome of the flush
// was on record, else what it was.
func TestUnstageAfterACrash(t *testing.T) {
	for point, want := range map[string]corev1alpha1.ReleaseOutcome{"started": unsure, "suspended": unsure, "removed": flushed} {
		t.Run(point, func(t *testing.T) {
			f := newUnstageFixture(t)
			clients := f.clients(t)
			reset := faults.Set("krbdplugin.unstage."+point, func() error { return errCrash })
			f.unavailable(t, "that dies")
			reset()
			f.restart(t)
			if _, err := f.n.Stage(t.Context(), f.req); eristatus.Reason(err) != eristatus.ReasonConflict {
				t.Fatalf("Stage after the crash: %v, want CONFLICT", err)
			}
			for range 2 {
				f.says(t, want, true, clients, "after the crash")
				f.restart(t)
			}
			// Of an earlier boot the plugin says nothing better, however well it ended.
			f.k.reboot()
			f.restart(t)
			f.says(t, unsure, false, nil, "after a reboot")
			if f.k.count() != 0 {
				t.Fatal("the mapping stayed")
			}
		})
	}
}

// TestRebootDuringAnUnstage: the device went with the host before every request
// was seen answered.
func TestRebootDuringAnUnstage(t *testing.T) {
	f := newUnstageFixture(t)
	reset := faults.Set("krbdplugin.unstage.started", func() error { return errCrash })
	f.unavailable(t, "that dies")
	reset()
	f.k.reboot()
	f.restart(t)
	f.says(t, unsure, false, nil, "after the reboot")
}

// TestUnstageOfADeviceInUse changes nothing: the guest goes on, and so does a
// repeated Stage.
func TestUnstageOfADeviceInUse(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	f.k.dm.setOpen(dmName(f.att()), true)
	f.unavailable(t, "of an open device")
	if d, _ := f.k.dm.state(dmName(f.att())); d.suspended || f.k.flushes != 0 {
		t.Fatalf("the open device is suspended (%v) or was flushed (%d)", d.suspended, f.k.flushes)
	}
	if resp, err := f.n.Stage(t.Context(), f.req); err != nil || device(t, resp) != f.dev {
		t.Fatalf("Stage of the device in use: %v, %v", resp, err)
	}
	f.k.dm.setOpen(dmName(f.att()), false)
	f.says(t, flushed, true, clients, "once it is closed")
}

// TestUnstageWithoutAnAnswer: while the cluster does not answer, the device
// stays, also over a restart. With the answer, everything is flushed.
func TestUnstageWithoutAnAnswer(t *testing.T) {
	for _, what := range []string{"the probe", "a request of the device", "the unmap"} {
		t.Run(what, func(t *testing.T) {
			f := newUnstageFixture(t)
			clients := f.clients(t)
			hang := func(on bool) { f.k.dm.setUndrained(dmName(f.att()), on) }
			if what == "the probe" {
				answer := make(chan struct{})
				hang = func(on bool) {
					if f.k.mu.Lock(); on {
						f.k.probeHang = answer
					} else {
						close(answer)
						f.k.probeHang = nil
					}
					f.k.mu.Unlock()
				}
			}
			if what == "the unmap" { // It answered until then.
				answer := make(chan struct{})
				hang = func(on bool) {
					if f.k.mu.Lock(); on {
						f.k.unmapHang = answer
					} else {
						close(answer)
						f.k.unmapHang = nil
					}
					f.k.mu.Unlock()
				}
			}
			hang(true)
			for range 2 {
				f.unavailable(t, "without an answer")
				f.unavailable(t, "again")
				if f.k.probes > 2 && what == "the probe" { // One of each plugin.
					t.Fatalf("%d probes wait for an answer", f.k.probes)
				}
				// The kernel takes the mapping off its list before it waits.
				if left := f.k.count(); (left == 0) != (what == "the unmap") || f.k.unmaps != 1-left {
					t.Fatalf("%d mappings are left after %d unmaps", left, f.k.unmaps)
				}
				if _, err := f.n.Stage(t.Context(), f.req); eristatus.Reason(err) != eristatus.ReasonConflict {
					t.Fatalf("Stage of the ending attachment: %v, want CONFLICT", err)
				}
				f.restart(t)
			}
			hang(false)
			f.says(t, flushed, true, clients, "once the cluster answers")
		})
	}
}

// TestAFlushWithoutAnAnswer: Ceph answered the read, and then no write of the flush.
// The Unstage ends all the same, and the next one waits for that flush and keeps
// what it said: the kernel says it once.
func TestAFlushWithoutAnAnswer(t *testing.T) {
	for _, c := range []struct {
		name    string
		err     error // the flush's, in the end
		restart bool
		want    corev1alpha1.ReleaseOutcome
		flushes int // of all calls
	}{
		{"that succeeds in the end", nil, false, flushed, 2},
		{"that fails in the end", syscall.EIO, false, unsure, 2},
		{"of a plugin that died meanwhile", nil, true, unsure, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newUnstageFixture(t)
			clients := f.clients(t)
			answer := make(chan struct{})
			f.k.set(func() { f.k.flushHang = answer })
			for range 2 {
				f.unavailable(t, "whose flush has no answer")
				d, _ := f.k.dm.state(dmName(f.att()))
				if r := f.record(); f.k.flushes != 1 || d.suspended || r.Flush != flushStarted || r.Drained {
					t.Fatalf("%d flushes, suspended %v, record %+v; want one flush under way, and the device in place", f.k.flushes, d.suspended, r)
				}
			}
			if c.restart {
				f.restart(t)
				f.unavailable(t, "while the dead plugin's flush has the device open")
			}
			f.k.set(func() { f.k.flushErr = c.err })
			close(answer)
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
				if d, _ := f.k.dm.state(dmName(f.att())); !d.open {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the flush does not end")
				}
			}
			f.k.set(func() { f.k.flushErr, f.k.flushHang = nil, nil })
			f.says(t, c.want, true, clients, "once Ceph answers")
			if f.k.flushes != c.flushes || f.k.count() != 0 {
				t.Fatalf("%d flushes, %d mappings left; want %d and none", f.k.flushes, f.k.count(), c.flushes)
			}
		})
	}
}

// TestTheReasonOfAnUnsureEnd: only a cut and a restart are a reason, and nothing takes
// a doubt back. The suite has the cases that a backend can see (conformance_test.go).
func TestTheReasonOfAnUnsureEnd(t *testing.T) {
	const none, over, cut = corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED, corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER, corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF
	died := func(t *testing.T, f *unstageFixture) {
		t.Helper()
		reset := faults.Set("krbdplugin.unstage.started", func() error { return errors.New("killed") })
		defer reset()
		f.unavailable(t, "that is killed as its flush starts")
	}
	for name, c := range map[string]struct {
		before func(t *testing.T, f *unstageFixture)
		want   corev1alpha1.UnsureReason
	}{
		"the host restarted":                  {func(t *testing.T, f *unstageFixture) { f.k.reboot(); f.restart(t) }, over},
		"the host restarted during the flush": {func(t *testing.T, f *unstageFixture) { died(t, f); f.k.reboot(); f.restart(t) }, over},
		"the plugin died during the flush":    {func(t *testing.T, f *unstageFixture) { died(t, f); f.restart(t) }, none},
		"the plugin died during the flush, and the host restarted later": {func(t *testing.T, f *unstageFixture) {
			died(t, f)
			f.restart(t)
			f.k.reboot()
			f.restart(t)
		}, over},
		"cut off": {func(t *testing.T, f *unstageFixture) { f.k.refuse(f.k.idOf(t, f.att())) }, cut},
		"cut off, and its flush fails for that": {func(t *testing.T, f *unstageFixture) {
			f.k.refuse(f.k.idOf(t, f.att()))
			f.k.set(func() { f.k.flushErr = syscall.EIO })
		}, cut},
		"the flush failed just before Ceph was seen to refuse it": {func(t *testing.T, f *unstageFixture) {
			t.Cleanup(faults.Set("krbdplugin.unstage.started", func() error {
				f.k.refuse(f.k.idOf(t, f.att()))
				f.k.set(func() { f.k.flushErr = syscall.EIO })
				return nil
			}))
		}, none},
		"the mapping was taken": {func(t *testing.T, f *unstageFixture) { f.k.forceUnmap(f.k.idOf(t, f.att())) }, none},
		"the state was lost":    {func(t *testing.T, f *unstageFixture) { f.loseState(t) }, none},
		"the state was lost, and the host restarted": {func(t *testing.T, f *unstageFixture) {
			f.loseState(t)
			f.k.reboot()
			f.restart(t)
		}, over},
	} {
		t.Run(name, func(t *testing.T) {
			f := newUnstageFixture(t)
			c.before(t, f)
			for _, when := range []string{"first", "again", "after a restart of the plugin"} {
				signed, err := f.unstage(t)
				if err != nil {
					t.Fatalf("Unstage, %s: %v", when, err)
				}
				st := &corev1alpha1.ReleaseStatement{}
				if err := proto.Unmarshal(signed.GetStatement(), st); err != nil {
					t.Fatal(err)
				}
				if st.GetOutcome() != unsure || st.GetUnsureReason() != c.want || st.GetHost().GetGeneration() != f.host.incarnation.GetGeneration() {
					t.Fatalf("Unstage, %s, says %v for %v of generation %q; want UNSURE for %v of %q", when, st.GetOutcome(), st.GetUnsureReason(), st.GetHost().GetGeneration(), c.want, f.host.incarnation.GetGeneration())
				}
				if when == "again" {
					f.restart(t)
				}
			}
		})
	}
}

// TestAGenerationIsOfOneBoot: under the name of another boot, or none, nothing is staged,
// also of an attachment that this boot does not know, and its Unstage is never clean,
// however often it comes and whatever came before it.
func TestAGenerationIsOfOneBoot(t *testing.T) {
	for _, mode := range []corev1alpha1.GrantMode{active, target} {
		t.Run(mode.String(), func(t *testing.T) {
			f := &unstageFixture{k: newFakeKernel(t), host: newTestHost(t), dir: t.TempDir(), req: fakeReq(newID("vol"), newID("att"), 1, mode)}
			f.restart(t)
			if _, err := f.n.Stage(t.Context(), f.req); err != nil {
				t.Fatal(err)
			}
			f.says(t, flushed, true, f.clients(t), "in the same boot")
			f.k.reboot()
			f.restart(t)
			// What the plugin had said it forgot, so only the name keeps a late Stage out.
			for range 2 {
				f.refusesStage(t, f.req)
				f.says(t, unsure, false, nil, "after the reboot")
				f.restart(t)
			}
			fresh := fakeReq(newID("vol"), newID("att"), 1, mode)
			for _, g := range []string{f.host.incarnation.GetGeneration(), "", "a-name-without-a-boot"} {
				fresh.Host.Generation = g
				f.refusesStage(t, fresh)
			}
			if f.k.count() != 0 {
				t.Fatal("a refused Stage mapped")
			}
			boot, _ := f.k.bootID()
			fresh.Host.Generation = subject.NewGeneration(boot)
			if _, err := f.n.Stage(t.Context(), fresh); err != nil {
				t.Fatalf("Stage under a generation of this boot: %v", err)
			}
		})
	}
}

// refusesStage checks that req is refused for its host's generation.
func (f *unstageFixture) refusesStage(t *testing.T, req *volumepluginv1alpha1.StageRequest) {
	t.Helper()
	if _, err := f.n.Stage(t.Context(), req); eristatus.Reason(err) != eristatus.ReasonStaleHostIncarnation {
		t.Fatalf("Stage under generation %q: %v, want STALE_HOST_INCARNATION", req.GetHost().GetGeneration(), err)
	}
}

// TestALostWriteStaysUnsure: the kernel reports a failed write of its cache
// once. A later flush that succeeds does not bring the write back.
func TestALostWriteStaysUnsure(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	f.k.flushErr = syscall.EIO
	f.k.dm.setUndrained(dmName(f.att()), true)
	f.unavailable(t, "whose flush fails while a request hangs")
	f.k.flushErr = nil
	f.k.dm.setUndrained(dmName(f.att()), false)
	f.restart(t)
	f.says(t, unsure, true, clients, "after the flush succeeds")
}

// TestAForcedUnmapIsUnsure: somebody took the mapping from under the device, with
// whatever requests it had.
func TestAForcedUnmapIsUnsure(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	f.k.forceUnmap(f.k.idOf(t, f.att()))
	f.says(t, unsure, false, clients, "after a forced unmap")
	f.restart(t)
	f.says(t, unsure, false, clients, "again")
}

// loseState empties the state directory while the host runs, and restarts the plugin.
func (f *unstageFixture) loseState(t *testing.T) {
	t.Helper()
	if err := os.Remove(filepath.Join(f.dir, stateFile)); err != nil {
		t.Fatal(err)
	}
	f.restart(t)
}

// TestALostStateIsUnsure: the plugin lost its state while the host ran. Whatever was
// here before may have been written, by clients that nobody names any more: whether a
// device is left or not, no end of it is clean, and nothing is staged. With the next
// boot that is over.
func TestALostStateIsUnsure(t *testing.T) {
	for name, before := range map[string]func(t *testing.T, f *unstageFixture) (clients []string){
		"the device is there": func(t *testing.T, f *unstageFixture) []string { return f.clients(t) },
		"it is unmapped": func(t *testing.T, f *unstageFixture) []string {
			f.says(t, flushed, true, f.clients(t), "with its state")
			return nil
		},
	} {
		for how, lose := range map[string]func(t *testing.T, f *unstageFixture){
			"deleted": func(t *testing.T, f *unstageFixture) { f.loseState(t) },
			"of an earlier boot": func(t *testing.T, f *unstageFixture) {
				if err := saveState(f.dir, &nodeState{Version: stateVersion, BootID: "earlier"}); err != nil {
					t.Fatal(err)
				}
				f.restart(t)
			},
		} {
			t.Run(name+", the state is "+how, func(t *testing.T) {
				f := newUnstageFixture(t)
				clients := before(t, f)
				lose(t, f)
				other := fakeReq(newID("vol"), newID("att"), 1, active)
				for range 2 {
					if _, err := f.n.Stage(t.Context(), other); status.Code(err) != codes.FailedPrecondition || eristatus.Reason(err) == eristatus.ReasonStaleHostIncarnation {
						t.Fatalf("Stage without a state: %v, want FailedPrecondition", err)
					}
					f.ready(t, false, "without a state")
					f.says(t, unsure, false, clients, "without a state")
					f.restart(t)
				}
				if f.k.count() != 0 {
					t.Fatal("the mapping stayed")
				}
				f.k.reboot()
				f.restart(t)
				f.ready(t, true, "after a reboot")
				f.says(t, unsure, false, nil, "after a reboot")
				boot, _ := f.k.bootID()
				other.Host.Generation = subject.NewGeneration(boot)
				if _, err := f.n.Stage(t.Context(), other); err != nil {
					t.Fatalf("Stage after a reboot: %v", err)
				}
			})
		}
	}
}

// TestTheMarkOfTheBoot: a flush failed, which nothing may turn into a clean end or into
// "never staged" while the host runs. The records and the mark that tells a new boot
// are in two directories; with either of them the plugin knows better.
func TestTheMarkOfTheBoot(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	f.k.set(func() { f.k.flushErr = syscall.EIO })
	f.says(t, unsure, true, clients, "whose flush fails")
	f.k.set(func() { f.k.flushErr = nil })

	f.restart(t)
	f.says(t, unsure, true, clients, "after a restart of the container")
	// Also what a plugin leaves that is killed as it begins, and one whose RunDir is
	// not the host's.
	for range 2 {
		if err := os.RemoveAll(runDir(f.dir)); err != nil {
			t.Fatal(err)
		}
		f.restart(t)
		f.ready(t, true, "without the mark")
		f.says(t, unsure, true, clients, "without the mark")
	}
	f.loseState(t)
	f.ready(t, false, "without the records")
	f.says(t, unsure, false, nil, "without the records")

	// It serves nothing if it cannot leave the mark.
	dir := t.TempDir()
	if err := os.WriteFile(runDir(dir), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Options{StateDir: dir, RunDir: runDir(dir), Log: slog.New(slog.DiscardHandler), kernel: f.k, sys: f.k.sys(), dm: f.k.dm, bootID: f.k.bootID}); err == nil {
		t.Fatal("the plugin began without leaving its mark")
	}
	// A mark that outlived a reboot, as RunDir is on a disk, is of that boot.
	f.k.reboot()
	f.restart(t)
	f.ready(t, true, "after a reboot that left the mark")
}

// TestAStatementNamesEveryClient: also those of mappings that are gone: a
// re-issued key's, and the read-only one of a promoted target.
func TestAStatementNamesEveryClient(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	conn, _ := rbdconn.Parse(f.req.GetConnection())
	conn.User, conn.Key = rbdconn.User(f.att(), 2), fakeKey()
	f.req.Connection = conn.Proto()
	if _, err := f.n.Stage(t.Context(), f.req); err != nil {
		t.Fatal(err)
	}
	clients = append(clients, f.clients(t)...)
	if len(clients) != 2 || clients[0] == clients[1] {
		t.Fatalf("clients %v, want two", clients)
	}
	f.says(t, flushed, true, clients, "after a re-issued key")

	f.req = fakeReq(newID("vol"), newID("att"), 2, target)
	if _, err := f.n.Stage(t.Context(), f.req); err != nil {
		t.Fatal(err)
	}
	clients = f.clients(t)
	if _, err := f.n.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	f.n.background.Wait()
	clients = append(clients, f.clients(t)...)
	if len(clients) != 2 {
		t.Fatalf("clients %v, want two", clients)
	}
	f.says(t, flushed, true, clients, "of a promoted target")
}

// TestATargetIsWritableFromItsPromote: before it a lost device costs nothing, from the
// Promote's record on it does, though the device was not swapped yet.
func TestATargetIsWritableFromItsPromote(t *testing.T) {
	for point, want := range map[string]corev1alpha1.ReleaseOutcome{"": flushed, "mapped": flushed, "recorded": unsure} {
		t.Run("the Promote dies at: "+point, func(t *testing.T) {
			f := newUnstageFixture(t)
			f.req = fakeReq(newID("vol"), newID("att"), 2, target)
			if _, err := f.n.Stage(t.Context(), f.req); err != nil {
				t.Fatal(err)
			}
			if point != "" {
				reset := faults.Set("krbdplugin.promote."+point, func() error { return errCrash })
				_, err := f.n.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: 2})
				reset()
				if err == nil {
					t.Fatal("Promote passed its fault")
				}
			}
			clients := slices.Clone(f.n.records[f.att()].Clients)
			ms, err := f.n.mappingsOf(f.att())
			if err != nil || len(ms) == 0 {
				t.Fatalf("mappings %v, %v", ms, err)
			}
			for _, m := range ms {
				f.k.forceUnmap(m.ID)
			}
			f.restart(t)
			f.says(t, want, want == flushed, clients, "of a device that was taken away")
		})
	}
}

// TestAStatementIsOfTheCurrentCertificate: a repeated Unstage signs with the
// certificate as it is then. Without a host or a binding there is no statement.
func TestAStatementIsOfTheCurrentCertificate(t *testing.T) {
	f := newUnstageFixture(t)
	f.says(t, flushed, true, f.clients(t), "")
	f.host.issue(t)
	pemCert, err := os.ReadFile(f.host.certFile)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := pem.Decode(pemCert)
	signed, err := f.unstage(t)
	if err != nil || !bytes.Equal(signed.GetCertificateChain()[0], cert.Bytes) {
		t.Fatalf("the repeated Unstage: %v; want it signed with the new certificate", err)
	}
	resp, err := f.n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: 1})
	if err != nil || resp.GetStatement() != nil {
		t.Fatalf("Unstage without a host: %v, %v; want no statement", resp, err)
	}
	if err := os.Remove(f.host.certFile); err != nil {
		t.Fatal(err)
	}
	f.unavailable(t, "without a certificate")
	f.host.issue(t)
	if _, err := f.unstage(t); err != nil {
		t.Fatal(err)
	}
}

// TestALookAtASuspendedDevice: udev may open the device after the plugin saw it
// closed. It gets errors, and the removal goes on.
func TestALookAtASuspendedDevice(t *testing.T) {
	f := newUnstageFixture(t)
	clients, name := f.clients(t), dmName(f.att())
	t.Cleanup(faults.Set("krbdplugin.unstage.suspended", func() error {
		f.k.dm.setOpen(name, true)
		time.AfterFunc(fakeBusyGrace/2, func() { f.k.dm.setOpen(name, false) })
		return nil
	}))
	f.says(t, flushed, true, clients, "of a device somebody looks at")
}

// record is a copy of the attachment's record.
func (f *unstageFixture) record() record {
	f.n.mu.Lock()
	defer f.n.mu.Unlock()
	return *f.n.records[f.att()]
}

// TestNoStatementWhileAClientLives: who unmapped, and that the mapping is off the
// list, does not matter: the host says nothing while the kernel has a client of the
// attachment. That it cannot tell holds up nobody: what it saw itself is enough.
func TestNoStatementWhileAClientLives(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	f.k.set(func() { f.k.strangers = []string{rbdconn.User(f.att(), 7), ""} })
	f.unavailable(t, "with a client of it left")
	f.restart(t)
	f.unavailable(t, "with a client of it left, after a restart")
	for what, set := range map[string]func(){
		"with a list that cannot be read": func() { f.k.strangers, f.k.clientsErr = nil, os.ErrPermission },
		"with a client without a name":    func() { f.k.strangers, f.k.clientsErr = []string{""}, nil },
	} {
		f.k.set(set)
		if f.says(t, flushed, true, clients, what).GetNoClientLeft() {
			t.Errorf("Unstage %s says that no client is left", what)
		}
	}
	f.k.set(func() { f.k.strangers, f.k.clientsErr = []string{rbdconn.User(newID("att"), 1), "admin"}, nil })
	if !f.says(t, flushed, true, clients, "beside clients of others").GetNoClientLeft() {
		t.Error("Unstage does not say that no client is left")
	}
}

// TestNoClientLeftSaysNothingOfWrites: after a failed Stage the host says that no
// client is left, which nobody else could; it had no device. Without a record it is
// not said, so not after a reboot either.
func TestNoClientLeftSaysNothingOfWrites(t *testing.T) {
	f := newUnstageFixture(t)
	f.k.reboot()
	f.restart(t)
	if f.says(t, unsure, false, nil, "after a reboot").GetNoClientLeft() {
		t.Error("a rebooted host speaks of the attachment's clients")
	}

	f = newUnstageFixture(t)
	f.req = fakeReq(newID("vol"), newID("att"), 1, active)
	f.k.set(func() { f.k.mapErr = syscall.EROFS })
	if _, err := f.n.Stage(t.Context(), f.req); err == nil {
		t.Fatal("the map did not fail")
	}
	if !f.says(t, flushed, true, nil, "after a failed Stage").GetNoClientLeft() {
		t.Error("the word that a failed Stage left no client is missing")
	}
	f.k.set(func() { f.k.mapErr = nil })
	if _, err := f.n.Stage(t.Context(), f.req); err == nil {
		t.Fatal("the attachment is staged after the word that no client is left")
	}

	f.req = fakeReq(newID("vol"), newID("att"), 1, active)
	if f.says(t, neverStaged, true, nil, "without a Stage").GetNoClientLeft() {
		t.Error("a host without a record speaks of the attachment's clients")
	}
}

// TestAMapUnderWayHoldsTheStatement: a plugin that died left a map in the kernel,
// whose client is on no list yet.
func TestAMapUnderWayHoldsTheStatement(t *testing.T) {
	f := newUnstageFixture(t)
	clients, mapped := f.clients(t), make(chan struct{})
	died, over := f.n, make(chan error, 1)
	entered := make(chan struct{})
	go func() {
		over <- died.inCall(f.att(), func() error { close(entered); <-mapped; return nil })
	}()
	<-entered
	f.restart(t)
	f.unavailable(t, "while a map is under way")
	close(mapped)
	if err := <-over; err != nil {
		t.Fatal(err)
	}
	f.says(t, flushed, true, clients, "once the map is over")
}

// set changes the fake kernel.
func (k *fakeKernel) set(change func()) {
	k.mu.Lock()
	defer k.mu.Unlock()
	change()
}

// TestASuspendThatWaitsHoldsNobodyUp: while one volume's Unstage waits in the kernel
// for its requests, the host's other volumes are staged and unstaged.
func TestASuspendThatWaitsHoldsNobodyUp(t *testing.T) {
	f := newUnstageFixture(t)
	hang := make(chan struct{})
	f.k.dm.mu.Lock()
	f.k.dm.devs[dmName(f.att())].hang = hang
	f.k.dm.mu.Unlock()
	answered := make(chan error, 1)
	go func() { _, err := f.unstage(t); answered <- err }()
	for deadline := time.Now().Add(5 * time.Second); f.record().Flush != flushStarted; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the Unstage does not get to its flush")
		}
	}
	other := make(chan error, 1)
	go func() {
		req := fakeReq(newID("vol"), newID("att"), 1, active)
		if _, err := f.n.Stage(t.Context(), req); err != nil {
			other <- err
			return
		}
		_, err := f.n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: 1})
		other <- err
	}()
	select {
	case err := <-other:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Error("another volume waits for the suspend")
	}
	select {
	case err := <-answered:
		t.Errorf("the Unstage did not wait: %v", err)
	default:
	}
	close(hang)
	if err := <-answered; err != nil {
		t.Fatal(err)
	}
}
