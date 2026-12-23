// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package endtoend

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/blockio"
	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/krbdplugin"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// The writer handoff of a live migration (design §4.24), on krbd: the
// reduced qualification run (plan B CW.4, reduced). Each host is a
// VolumePlugin of its own state directory on the VM's kernel, its
// mappings its own kernel clients (noshare): what the provider fences and
// hands over are client instances, as across hosts. The guest is a
// writer of numbered blocks through the staged device, paused across the
// handoff as a migrating guest is.

const (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	// blockSize is the guest's write; the guest writes block n at n.
	blockSize = 4096
	// poison is where a stale writer tries to write: it must never land.
	poison = 60 << 20
	// maxBlocks bounds the guest's writes, below poison.
	maxBlocks = poison/blockSize - 2
)

// host is one host's VolumePlugin, with its own state directory.
type host struct {
	name string
	dir  string
	p    *krbdplugin.Plugin
	vn   volumepluginv1alpha1.VolumePluginClient
}

func newHost(t *testing.T, name string) *host {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "e2e-"+name+"-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	h := &host{name: name, dir: dir}
	h.restart(t)
	return h
}

// restart is the host's agent dying and starting again, on its state
// directory: what it made in the kernel stays.
func (h *host) restart(t *testing.T) {
	t.Helper()
	p, err := krbdplugin.New(krbdplugin.Options{StateDir: h.dir, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	h.p = p
	h.vn = volumepluginv1alpha1.NewVolumePluginClient(eritest.Serve(t, p.Register))
}

// provider is the VolumeRuntime, which a test may crash and start again.
type provider struct {
	cfg rbdruntime.Config
	rt  *rbdruntime.Runtime
	vr  volumeruntimev1alpha1.VolumeRuntimeClient
}

func newProvider(t *testing.T) *provider {
	t.Helper()
	c := cephtest.Shared(t)
	p := &provider{cfg: rbdruntime.Config{ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(),
		PlainHTTPRegistries: []string{registry.Host}, Log: slog.New(slog.DiscardHandler)}}
	p.restart(t)
	return p
}

func (p *provider) restart(t *testing.T) {
	t.Helper()
	if p.rt != nil {
		p.rt.Close()
	}
	rt, err := rbdruntime.New(p.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	p.rt = rt
	p.vr = volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
}

// volume is a volume of the provider's, deleted when the test ends.
func (p *provider) volume(t *testing.T, size int64) string {
	t.Helper()
	vol := id("vol")
	if _, err := p.vr.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: vol, SizeBytes: size}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = p.vr.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
	})
	return vol
}

// attachment is a published and staged attachment, its device open as
// the hypervisor opens it.
type attachment struct {
	id    string
	vol   string
	epoch int64
	h     *host
	path  string
	disk  *blockio.Device
}

// attach publishes and stages vol at epoch in mode on h, and opens its
// device read-write, after checking it is the attachment's.
func (p *provider) attach(t *testing.T, h *host, vol string, epoch int64, mode corev1alpha1.GrantMode) *attachment {
	t.Helper()
	a := &attachment{id: id("att"), vol: vol, epoch: epoch, h: h}
	t.Cleanup(func() {
		_, _ = p.vr.Unpublish(context.Background(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: a.id, VolumeId: vol, Epoch: epoch})
	})
	pub, err := eritest.PublishBound(t.Context(), p.vr, &volumeruntimev1alpha1.PublishRequest{AttachmentId: a.id, VolumeId: vol, Epoch: epoch, Mode: mode}, h.name, eritest.HostAddr(t, cephtest.Shared(t).MonHost))
	if err != nil {
		t.Fatalf("Publish and AuthorizeHost at epoch %d: %v", epoch, err)
	}
	t.Cleanup(func() { a.unstage(t) })
	st, err := h.vn.Stage(t.Context(), &volumepluginv1alpha1.StageRequest{AttachmentId: a.id, VolumeId: vol, Epoch: epoch, Mode: mode, Connection: pub.GetConnection()})
	if err != nil {
		t.Fatalf("Stage on %s at epoch %d: %v", h.name, epoch, err)
	}
	a.path = st.GetDevice().GetBlockPath()
	a.verify(t)
	if a.disk, err = blockio.Open(a.path, false); err != nil {
		t.Fatal(err)
	}
	return a
}

// verify checks, from sysfs, that a's device is its: a krbd mapping of
// a's image, or the dm device ectobase-<a.id> (with its UUID) over one,
// before the test reads or writes it. It returns the krbd device ids under
// it.
func (a *attachment) verify(t *testing.T) []string {
	t.Helper()
	c := cephtest.Shared(t)
	var st unix.Stat_t
	if err := unix.Stat(a.path, &st); err != nil {
		t.Fatal(err)
	}
	sys := fmt.Sprintf("/sys/dev/block/%d:%d", unix.Major(st.Rdev), unix.Minor(st.Rdev))
	read := func(p string) string {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(b))
	}
	var rbds []string
	if strings.HasPrefix(a.path, "/dev/mapper/") {
		if name, uuid := read(sys+"/dm/name"), read(sys+"/dm/uuid"); name != "ectobase-"+a.id || uuid != "ectobase-krbd-"+a.id {
			t.Fatalf("%s is dm %s (%s), not attachment %s's: refusing to use it", a.path, name, uuid, a.id)
		}
		slaves, err := os.ReadDir(sys + "/slaves")
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range slaves {
			rbds = append(rbds, strings.TrimPrefix(s.Name(), "rbd"))
		}
	} else {
		rbds = []string{strings.TrimPrefix(filepath.Base(a.path), "rbd")}
	}
	for _, n := range rbds {
		dir := "/sys/bus/rbd/devices/" + n
		got := [4]string{read(dir + "/pool"), read(dir + "/pool_ns"), read(dir + "/name"), read(dir + "/config_info")}
		if got[0] != c.Pool || got[1] != a.vol || got[2] != cephtest.Image || !strings.Contains(got[3], "name="+rbdconn.User(a.id, 1)+",") {
			t.Fatalf("%s is over rbd%s, which maps %v: refusing to use it", a.path, n, got[:3])
		}
	}
	return rbds
}

// unstage closes the device and unstages the attachment, once.
func (a *attachment) unstage(t *testing.T) {
	t.Helper()
	if a.disk == nil {
		return
	}
	_ = a.disk.Close()
	a.disk = nil
	if _, err := a.h.vn.Unstage(context.Background(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: a.id, VolumeId: a.vol, Epoch: a.epoch}); err != nil {
		t.Errorf("Unstage on %s: %v", a.h.name, err)
	}
}

// block is guest block n's content: n, then a pattern.
func block(n int64) []byte {
	b := bytes.Repeat([]byte{byte(n), 'e', 'c', 't', 'o'}, blockSize/5+1)[:blockSize]
	binary.LittleEndian.PutUint64(b, uint64(n))
	return b
}

// tryWrite writes b at off through d, within a bound: a cut-off client's
// write fails, or may hang.
func tryWrite(d *blockio.Device, b []byte, off int64) error {
	done := make(chan error, 1)
	go func() {
		_, err := d.WriteAt(b, off)
		if err == nil {
			err = d.Flush()
		}
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		return errors.New("the write hangs")
	}
}

// guest writes block after block through the device it runs on, until
// paused; the next block goes on with the next device it resumes on.
type guest struct {
	mu      sync.Mutex
	next    int64
	stop    chan struct{}
	stopped chan error
}

func (g *guest) resume(d *blockio.Device) {
	g.stop, g.stopped = make(chan struct{}), make(chan error, 1)
	go func() {
		for {
			select {
			case <-g.stop:
				g.stopped <- nil
				return
			default:
			}
			g.mu.Lock()
			n := g.next
			g.mu.Unlock()
			if n >= maxBlocks {
				// The guest's disk is full: it idles.
				time.Sleep(10 * time.Millisecond)
				continue
			}
			if _, err := d.WriteAt(block(n), n*blockSize); err != nil {
				g.stopped <- fmt.Errorf("block %d: %w", n, err)
				return
			}
			g.mu.Lock()
			g.next++
			g.mu.Unlock()
			time.Sleep(3 * time.Millisecond)
		}
	}()
}

// pause stops the guest, as a migration freezes it, and returns how many
// blocks it wrote.
func (g *guest) pause(t *testing.T) int64 {
	t.Helper()
	close(g.stop)
	if err := <-g.stopped; err != nil {
		t.Fatalf("the guest's write: %v", err)
	}
	return g.next
}

// readImage reads n bytes of vol's image at off as the admin.
func readImage(t *testing.T, vol string, off int64, n int) []byte {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(vol)
	img, err := rbd.OpenImageReadOnly(ioctx, cephtest.Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	got := make([]byte, n)
	if _, err := img.ReadAt(got, off); err != nil {
		t.Fatal(err)
	}
	return got
}

// lockOwners returns the owners of vol's exclusive lock.
func lockOwners(t *testing.T, vol string) []string {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(vol)
	img, err := rbd.OpenImageReadOnly(ioctx, cephtest.Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	_, ls, err := img.ListLockers()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range ls {
		out = append(out, l.Client)
	}
	return out
}

// clientOf returns krbd device n's client ("client.<gid>").
func clientOf(t *testing.T, n string) string {
	t.Helper()
	b, err := os.ReadFile("/sys/bus/rbd/devices/" + n + "/client_id")
	if err != nil {
		t.Fatal(err)
	}
	return "client." + strings.TrimPrefix(strings.TrimSpace(string(b)), "client")
}

// unrelated is a volume another workload of the hosts writes: a handoff
// must not touch it (per-instance blocklisting, design A26).
type unrelated struct {
	a *attachment
	n int64
}

func (u *unrelated) write(t *testing.T, when string) {
	t.Helper()
	if err := tryWrite(u.a.disk, block(u.n), u.n*blockSize); err != nil {
		t.Fatalf("an unrelated volume on %s, %s: %v", u.a.h.name, when, err)
	}
	u.n++
}

// handoff is one hop's knobs.
type handoff struct {
	// crashProvider and crashPlugin name a fault point (faults) at which
	// the provider's, or the target agent's, Promote dies; it is then
	// restarted and promotes again.
	crashProvider, crashPlugin string
	// queued: a write into the target's device while its dm device is
	// suspended (crashPlugin "suspended" or later), which must land on
	// the read-write mapping once resumed.
	queued bool
}

// migrate moves the guest of vol from src to a new target at epoch on h:
// the target staged (read-only, no lock, no write) while the guest writes
// on, the guest paused, the handoff (the provider's Promote, then the
// target's), the guest resumed on the target, the source's late write
// refused and never landing, the source retired with its evidence, and
// the source's fence released on it.
func (p *provider) migrate(t *testing.T, g *guest, src *attachment, h *host, epoch int64, o handoff) *attachment {
	t.Helper()
	vol := src.vol
	owners := lockOwners(t, vol)
	dst := p.attach(t, h, vol, epoch, target)
	rbds := dst.verify(t)
	if len(rbds) != 1 || !strings.Contains(readSys(t, rbds[0], "config_info"), ",ro ") {
		t.Fatalf("the staged target is over %v, want one read-only mapping", rbds)
	}
	// Staged: no lock taken, no write possible (§4.24 tests 1, 2, 3).
	if err := tryWrite(dst.disk, block(0), poison); err == nil {
		t.Fatal("the staged target writes")
	}
	time.Sleep(200 * time.Millisecond) // the guest writes on meanwhile
	if got := lockOwners(t, vol); !slices.Equal(got, owners) {
		t.Fatalf("the lock moved during the prepare: %v, was %v", got, owners)
	}
	last := g.pause(t)
	if last > 0 && !bytes.Equal(readImage(t, vol, (last-1)*blockSize, blockSize), block(last-1)) {
		t.Fatal("the guest's last write before the pause is not on the image")
	}

	promoteNode := func() error {
		_, err := h.vn.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: dst.id, VolumeId: vol, Epoch: epoch})
		return err
	}
	// The target's Promote before the provider's: its user may not write
	// and the source holds the lock, so it maps nothing and changes nothing.
	if err := promoteNode(); status.Code(err) != codes.Unavailable {
		t.Fatalf("%s's Promote before the provider's: %v, want Unavailable", h.name, err)
	}
	if again := dst.verify(t); !slices.Equal(again, rbds) {
		t.Fatalf("the refused Promote changed the staging: over %v, was %v", again, rbds)
	}
	if got := lockOwners(t, vol); !slices.Equal(got, owners) {
		t.Fatalf("the refused Promote moved the lock: %v, was %v", got, owners)
	}

	start := time.Now()
	promoteBackend := func() error {
		_, err := p.vr.Promote(t.Context(), eritest.Promote(dst.id, vol, epoch, h.name))
		return err
	}
	if o.crashProvider != "" {
		reset := faults.Set("rbdruntime.handoff."+o.crashProvider, func() error { return errors.New("the provider died") })
		if err := promoteBackend(); err == nil {
			t.Fatal("the provider's Promote passed its fault")
		}
		reset()
		p.restart(t)
	}
	for i := range 2 { // the second: a lost answer, repeated
		if err := promoteBackend(); err != nil {
			t.Fatalf("the provider's Promote (%d): %v", i, err)
		}
	}
	var queued chan error
	if o.crashPlugin != "" {
		reset := faults.Set("krbdplugin.promote."+o.crashPlugin, func() error { return errors.New("the agent died") })
		if err := promoteNode(); err == nil {
			t.Fatal("the agent's Promote passed its fault")
		}
		reset()
		if o.queued {
			queued = make(chan error, 1)
			go func() { queued <- tryWrite(dst.disk, block(-1), poison-blockSize) }()
			time.Sleep(500 * time.Millisecond)
		}
		h.restart(t)
	}
	for i := range 2 {
		if err := promoteNode(); err != nil {
			t.Fatalf("%s's Promote (%d): %v", h.name, i, err)
		}
	}
	t.Logf("handoff to %s at epoch %d took %v", h.name, epoch, time.Since(start))
	if queued != nil {
		if err := <-queued; err != nil {
			t.Fatalf("the write queued in the suspended device: %v", err)
		}
		if !bytes.Equal(readImage(t, vol, poison-blockSize, blockSize), block(-1)) {
			t.Fatal("the write queued in the suspended device did not land")
		}
	}
	rbds = dst.verify(t)
	if len(rbds) != 1 || strings.Contains(readSys(t, rbds[0], "config_info"), ",ro ") || !strings.Contains(readSys(t, rbds[0], "config_info"), ",exclusive") {
		t.Fatalf("the promoted target is over %v, want one exclusive read-write mapping", rbds)
	}
	if got := lockOwners(t, vol); len(got) != 1 || got[0] != clientOf(t, rbds[0]) {
		t.Fatalf("the lock after the handoff: %v, want the target's %s", got, clientOf(t, rbds[0]))
	}

	// The source's delayed write: refused, and never on the image.
	if err := tryWrite(src.disk, block(-2), poison); err == nil {
		t.Fatal("the source writes after the handoff")
	}
	g.resume(dst.disk)
	time.Sleep(300 * time.Millisecond)

	// The source retires: its hypervisor gone, its Unstage unmaps, and
	// reports the evidence; an operator releases its fence on it.
	src.unstage(t)
	ev, ok := src.h.p.Retired(src.id)
	if !ok || len(ev.Unmapped) == 0 {
		t.Fatalf("no retirement evidence of the source on %s: %+v", src.h.name, ev)
	}
	if _, err := p.vr.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: src.id, VolumeId: vol, Epoch: src.epoch}); err != nil {
		t.Fatal(err)
	}
	p.release(t, src, ev)
	if bytes.Equal(readImage(t, vol, poison, blockSize), block(-2)) {
		t.Fatal("the source's late write landed")
	}
	return dst
}

func readSys(t *testing.T, n, f string) string {
	t.Helper()
	b, err := os.ReadFile("/sys/bus/rbd/devices/" + n + "/" + f)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

// release releases the fence obligations of attachment a, which its
// retirement ev evidences: every entry is a client it unmapped.
func (p *provider) release(t *testing.T, a *attachment, ev krbdplugin.Retirement) {
	t.Helper()
	obs, seq, err := p.rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, o := range obs {
		if o.Holder != "attachment/"+a.id {
			continue
		}
		addr, ok := strings.CutPrefix(o.Entry, "addr ")
		if !ok || !slices.Contains(ev.Unmapped, addr) {
			t.Fatalf("obligation %s (%s) is not of a client the retirement unmapped (%v)", o.ID, o.Entry, ev.Unmapped)
		}
		ids = append(ids, o.ID)
	}
	if len(ids) == 0 {
		t.Fatalf("no fence obligation cuts attachment %s off", a.id)
	}
	if _, err := p.rt.ReleaseFence(t.Context(), rbdruntime.FenceRelease{Obligations: ids, AsOf: seq, Evidence: rbdruntime.EvidenceUnmapped,
		Note: fmt.Sprintf("the test: %s unmapped %v at %s", a.h.name, ev.Unmapped, ev.At.Format(time.RFC3339))}); err != nil {
		t.Fatal(err)
	}
}

// TestHandoffABCA: a guest writing on, moved A→B→C→A, each hop a writer
// handoff (§4.24 tests 1–5, 14, 17, 18): the target staged without
// writer authority; the source excluded at the handoff, its late write
// refused; a lost answer repeated at each hop; at B→C the provider dies
// in the middle of the handoff, and C's agent with its dm device
// suspended and the new table loaded, a guest write queued in it; at the
// end every block the guest wrote is on the image, no stale write is,
// and no fence entry, mapping, dm device or held key is left over.
// Volumes of other workloads on the same hosts keep writing throughout.
func TestHandoffABCA(t *testing.T) {
	p := newProvider(t)
	hosts := map[string]*host{}
	for _, n := range []string{"A", "B", "C"} {
		hosts[n] = newHost(t, "host-"+n)
	}
	var others []*unrelated
	for _, n := range []string{"A", "B", "C", "A", "B", "C"} {
		others = append(others, &unrelated{a: p.attach(t, hosts[n], p.volume(t, 16<<20), 1, active)})
	}
	writeOthers := func(when string) {
		for _, u := range others {
			u.write(t, when)
		}
	}
	writeOthers("before")

	vol := p.volume(t, 64<<20)
	g := &guest{}
	cur := p.attach(t, hosts["A"], vol, 1, active)
	g.resume(cur.disk)
	time.Sleep(300 * time.Millisecond)
	for i, hop := range []struct {
		to string
		o  handoff
	}{
		{"B", handoff{}},
		{"C", handoff{crashProvider: "revoked", crashPlugin: "loaded", queued: true}},
		{"A", handoff{crashPlugin: "mapped"}},
	} {
		cur = p.migrate(t, g, cur, hosts[hop.to], int64(i+2), hop.o)
		writeOthers("after the handoff to " + hop.to)
	}
	n := g.pause(t)
	t.Logf("the guest wrote %d blocks across A→B→C→A", n)
	got := readImage(t, vol, 0, int(n)*blockSize)
	for b := range n {
		if !bytes.Equal(got[b*blockSize:(b+1)*blockSize], block(b)) {
			t.Fatalf("block %d of the guest is not on the image", b)
		}
	}
	cur.unstage(t)
	for _, u := range others {
		u.a.unstage(t)
	}
	// Nothing accumulated: no fence entry of the volume, no mapping, dm
	// device or held key of the test's attachments.
	obs, _, err := p.rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range obs {
		if o.Volume == vol {
			t.Fatalf("a fence obligation of the volume stays: %+v", o)
		}
	}
	if ms, _ := os.ReadDir("/sys/bus/rbd/devices"); len(ms) != 0 {
		t.Fatalf("%d mappings stay", len(ms))
	}
	if dms, _ := filepath.Glob("/dev/mapper/ectobase-*"); len(dms) != 0 {
		t.Fatalf("dm devices stay: %v", dms)
	}
	if keys := liveCephKeys(t); len(keys) > 0 {
		t.Fatalf("a ceph key stays:\n%s", strings.Join(keys, "\n"))
	}
}

// TestHandoffAbortBeforeTheTransfer: a migration aborted before the
// handoff (the target unstaged and unpublished, §4.24 test 7) revokes the
// target only: the source writes on, keeps its lock, is fenced by no
// entry, and is published again.
func TestHandoffAbortBeforeTheTransfer(t *testing.T) {
	p := newProvider(t)
	a, b := newHost(t, "host-A"), newHost(t, "host-B")
	vol := p.volume(t, 64<<20)
	src := p.attach(t, a, vol, 1, active)
	g := &guest{}
	g.resume(src.disk)
	owners := lockOwners(t, vol)
	dst := p.attach(t, b, vol, 2, target)
	time.Sleep(300 * time.Millisecond)
	dst.unstage(t)
	if _, err := p.vr.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: dst.id, VolumeId: vol, Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	n := g.pause(t)
	if got := lockOwners(t, vol); !slices.Equal(got, owners) {
		t.Fatalf("the lock after the abort: %v, was %v", got, owners)
	}
	if !bytes.Equal(readImage(t, vol, (n-1)*blockSize, blockSize), block(n-1)) {
		t.Fatal("the source's last write is not on the image")
	}
	if _, err := eritest.PublishBound(t.Context(), p.vr, &volumeruntimev1alpha1.PublishRequest{AttachmentId: src.id, VolumeId: vol, Epoch: 1, Mode: active}, src.h.name, eritest.HostAddr(t, cephtest.Shared(t).MonHost)); err != nil {
		t.Fatalf("Publish of the source after the abort: %v", err)
	}
	obs, _, err := p.rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range obs {
		if o.Holder == "attachment/"+src.id {
			t.Fatalf("the abort fenced the source: %+v", o)
		}
	}
	// A Promote now (the attempt's) finds no target.
	_, err = p.vr.Promote(t.Context(), eritest.Promote(dst.id, vol, 2, dst.h.name))
	if status.Code(err) == codes.OK {
		t.Fatal("a Promote of the aborted target succeeded")
	}
}

// liveCephKeys returns the lines of /proc/keys of "ceph" keys not
// invalidated (a ceph key shows no description).
func liveCephKeys(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile("/proc/keys")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) > 7 && f[7] == "ceph" && !strings.ContainsRune(f[1], 'i') {
			out = append(out, l)
		}
	}
	return out
}

// TestHandoffDestinationDiesAfterPromotion: the target dies after its
// storage handoff (§4.24 test 8). Recovery fences the target's epoch and
// the volume goes to a new holder elsewhere, never back to the source:
// the source's client stays cut off and its attachment stale.
func TestHandoffDestinationDiesAfterPromotion(t *testing.T) {
	p := newProvider(t)
	a, b, c := newHost(t, "host-A"), newHost(t, "host-B"), newHost(t, "host-C")
	vol := p.volume(t, 64<<20)
	src := p.attach(t, a, vol, 1, active)
	if err := tryWrite(src.disk, block(0), 0); err != nil {
		t.Fatal(err)
	}
	dst := p.attach(t, b, vol, 2, target)
	if _, err := p.vr.Promote(t.Context(), eritest.Promote(dst.id, vol, 2, dst.h.name)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.vn.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: dst.id, VolumeId: vol, Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	if err := tryWrite(dst.disk, block(1), blockSize); err != nil {
		t.Fatal(err)
	}
	// B dies; recovery fences epoch 2.
	if _, err := p.vr.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: 2, Reason: "Manual"}); err != nil {
		t.Fatal(err)
	}
	if err := tryWrite(dst.disk, block(-3), poison); err == nil {
		t.Fatal("the fenced target writes")
	}
	next := p.attach(t, c, vol, 3, active)
	if err := tryWrite(next.disk, block(2), 2*blockSize); err != nil {
		t.Fatalf("the recovered holder's write: %v", err)
	}
	got := readImage(t, vol, 0, 3*blockSize)
	for n := range int64(3) {
		if !bytes.Equal(got[n*blockSize:(n+1)*blockSize], block(n)) {
			t.Fatalf("block %d after the recovery", n)
		}
	}
	if err := tryWrite(src.disk, block(-4), poison); err == nil {
		t.Fatal("the source writes again")
	}
	if _, err := p.vr.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{AttachmentId: src.id, VolumeId: vol, Epoch: 1, Mode: active}); status.Code(err) == codes.OK {
		t.Fatal("the source was published again")
	}
	if bytes.Equal(readImage(t, vol, poison, blockSize), block(-4)) || bytes.Equal(readImage(t, vol, poison, blockSize), block(-3)) {
		t.Fatal("a stale write landed")
	}
}
