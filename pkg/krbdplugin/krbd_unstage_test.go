// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// How a host lets go of a volume (unstage.go), on krbd.

// krbdFixture is an attachment staged read-write on the real kernel.
type krbdFixture struct {
	unstageFixture
	vol string
}

func newKrbdFixture(t *testing.T) *krbdFixture {
	t.Helper()
	f := &krbdFixture{unstageFixture: unstageFixture{host: newTestHost(t), dir: newStateDir(t)}, vol: newVolume(t, nil)}
	f.restart(t)
	f.req = stageReq(t, f.vol, newID("att"), 1, active, false)
	resp, err := f.n.Stage(t.Context(), f.req)
	if err != nil {
		t.Fatal(err)
	}
	f.dev = device(t, resp)
	verifyDevice(t, f.dev, cephtest.Shared(t).Pool, f.vol, cephtest.Image)
	return f
}

func (f *krbdFixture) restart(t *testing.T) {
	t.Helper()
	n, err := New(Options{StateDir: f.dir, Log: slog.New(slog.NewTextHandler(t.Output(), nil)), CertFile: f.host.certFile, KeyFile: f.host.keyFile, drainTimeout: 3 * time.Second, busyGrace: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	f.n = n
}

// cached writes data at off into the kernel's cache of the device, as a VMM
// without O_DIRECT would, and returns the open file.
func (f *krbdFixture) cached(t *testing.T, data []byte, off int64) *os.File {
	t.Helper()
	d, err := os.OpenFile(f.dev, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt(data, off); err != nil {
		t.Fatal(err)
	}
	return d
}

// gone checks that no device of the attachment is left.
func (f *krbdFixture) gone(t *testing.T) {
	t.Helper()
	if ms, err := f.n.mappingsOf(f.att()); err != nil || len(ms) != 0 {
		t.Errorf("mappings stay: %+v, %v", ms, err)
	}
	if info, err := f.n.dm.Info(dmName(f.att())); err != nil || info.Exists {
		t.Errorf("the dm device: %+v, %v; want it gone", info, err)
	}
	if _, err := os.Stat(f.dev); !os.IsNotExist(err) {
		t.Errorf("the node %s stays: %v", f.dev, err)
	}
}

// pauseOSDs makes the cluster answer no read or write until the returned func runs.
// The OSD, which answers whoever does not know of it yet, tells them with its answer:
// it has the map when pauseOSDs returns.
func pauseOSDs(t *testing.T) (answer func()) {
	t.Helper()
	monCmd(t, map[string]any{"prefix": "osd set", "key": "pause"})
	answer = sync.OnceFunc(func() { monCmd(t, map[string]any{"prefix": "osd unset", "key": "pause"}) })
	t.Cleanup(answer)
	admin, err := cephtest.Shared(t).Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Shutdown()
	dump, _, err := admin.MonCommand([]byte(`{"prefix": "osd dump", "format": "json"}`))
	if err != nil {
		t.Fatal(err)
	}
	var paused struct{ Epoch int }
	if err := json.Unmarshal(dump, &paused); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the OSD has the paused map", func() bool {
		out, _, err := admin.OsdCommand(0, [][]byte{[]byte(`{"prefix": "status", "format": "json"}`)})
		if err != nil {
			t.Fatal(err)
		}
		var osd struct {
			Newest int `json:"newest_map,string"`
		}
		if err := json.Unmarshal(out, &osd); err != nil {
			t.Fatal(err)
		}
		return osd.Newest >= paused.Epoch
	})
	return answer
}

// knowsThePause waits until f's kernel client has the map that pauses the OSDs. It
// asks for it with a request: that one is answered, or waits for the pause's end.
func knowsThePause(t *testing.T, f *krbdFixture) {
	t.Helper()
	m := oneMapping(t, f.n, f.att())
	go func() { _ = os.WriteFile(fmt.Sprintf("/sys/bus/rbd/devices/%d/refresh", m.ID), []byte("1"), 0) }()
	waitPaused(t, m.ClientID)
}

// waitPaused waits until the kernel's ceph client, client<gid>, has the map that
// pauses the OSDs.
func waitPaused(t *testing.T, client string) {
	t.Helper()
	eventually(t, "the client has the paused map", func() bool {
		maps, _ := filepath.Glob(cephDebugfs + "/*." + client + "/osdmap")
		if len(maps) != 1 {
			t.Fatalf("the osdmap of %s: %v", client, maps)
		}
		b, err := os.ReadFile(maps[0])
		if err != nil {
			t.Fatal(err)
		}
		var epoch, barrier, flags int
		if _, err := fmt.Sscanf(string(b), "epoch %d barrier %d flags %v", &epoch, &barrier, &flags); err != nil {
			t.Fatalf("%q: %v", b, err)
		}
		const pausedReadsAndWrites = 1<<2 | 1<<3
		return flags&pausedReadsAndWrites == pausedReadsAndWrites
	})
}

func blocklist(t *testing.T, f *krbdFixture) {
	t.Helper()
	_, addr := verifyDevice(t, f.dev, cephtest.Shared(t).Pool, f.vol, cephtest.Image)
	blocklistAddr(t, addr)
	// An OSD refuses the client once it has the map: with the next operation of one
	// who has.
	readImage(t, f.vol, 0)
}

func blocklistAddr(t *testing.T, addr string) {
	t.Helper()
	monCmd(t, map[string]any{"prefix": "osd blocklist", "blocklistop": "add", "addr": addr})
	t.Cleanup(func() {
		monCmd(t, map[string]any{"prefix": "osd blocklist", "blocklistop": "rm", "addr": addr})
	})
}

// TestKrbdUnstageFlushes: what the guest wrote is on the image when the host
// says so, also what the kernel still had cached.
func TestKrbdUnstageFlushes(t *testing.T) {
	requireKrbd(t)
	f := newKrbdFixture(t)
	clients := f.clients(t)
	d := f.cached(t, pattern(7), 1<<20)
	f.unavailable(t, "of an open device")
	if _, err := d.WriteAt(pattern(8), 2<<20); err != nil {
		t.Fatalf("a write after the refused Unstage: %v", err)
	}
	_ = d.Close()
	f.says(t, flushed, true, clients, "once it is closed")
	for i, off := range []int64{1 << 20, 2 << 20} {
		if !bytes.Equal(readImage(t, f.vol, off), pattern(byte(7+i))) {
			t.Fatalf("the cached write at %d is not on the image", off)
		}
	}
	f.gone(t)
}

// TestKrbdUnstageOfABlocklistedClient: the client was cut off with a write
// cached: UNSURE, settled, and nothing of the device stays.
func TestKrbdUnstageOfABlocklistedClient(t *testing.T) {
	requireKrbd(t)
	// krbd reads a block that was never written without asking Ceph.
	t.Run("never written", func(t *testing.T) {
		f := newKrbdFixture(t)
		clients := f.clients(t)
		blocklist(t, f)
		f.says(t, unsure, true, clients, "of a blocklisted client that never wrote")
		f.gone(t)
	})
	for _, dirty := range []bool{false, true} {
		t.Run(fmt.Sprintf("a cached write %v", dirty), func(t *testing.T) {
			f := newKrbdFixture(t)
			clients := f.clients(t)
			d := f.cached(t, pattern(1), 0)
			if err := d.Sync(); err != nil {
				t.Fatal(err)
			}
			blocklist(t, f)
			if dirty {
				if _, err := d.WriteAt(pattern(2), 0); err != nil {
					t.Fatal(err)
				}
			}
			_ = d.Close()
			start := time.Now()
			f.says(t, unsure, true, clients, "of a blocklisted client")
			t.Logf("Unstage of a blocklisted client took %v", time.Since(start))
			f.gone(t)
			f.restart(t)
			f.says(t, unsure, true, clients, "again")
			if !bytes.Equal(readImage(t, f.vol, 0), pattern(1)) {
				t.Fatal("the image does not hold the write from before")
			}
		})
	}
}

// heldKernel closes unmaps as it is about to unmap, and goes on once on is closed.
type heldKernel struct {
	kernel
	unmaps, on chan struct{}
}

func (k heldKernel) Unmap(id int) error {
	close(k.unmaps)
	<-k.on
	return k.kernel.Unmap(id)
}

// writeDirect writes a pattern to block device dev at off, past the page cache.
func writeDirect(t *testing.T, dev string, off int64) {
	t.Helper()
	d := openDev(t, dev, false)
	if _, err := d.WriteAt(pattern(9), off); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestKrbdUnstageWithoutAnAnswer: the cluster is out of reach: the device stays
// and is not suspended for long, whatever the plugin waits for, and once the
// cluster answers it is flushed.
func TestKrbdUnstageWithoutAnAnswer(t *testing.T) {
	requireKrbd(t)
	for _, written := range []bool{false, true} {
		t.Run(fmt.Sprintf("the probe, the first block written %v", written), func(t *testing.T) {
			f := newKrbdFixture(t)
			clients := f.clients(t)
			if written {
				writeDirect(t, f.dev, 0)
			}
			answer := pauseOSDs(t)
			knowsThePause(t, f)
			for range 2 {
				start := time.Now()
				f.unavailable(t, "while the cluster does not answer")
				t.Logf("Unavailable after %v", time.Since(start))
			}
			if f.record().Drained {
				t.Error("it is final before Ceph answered")
			}
			answer()
			f.says(t, flushed, true, clients, "once the cluster answers")
			f.gone(t)
		})
	}
	// The unmap waits, and no other volume of the host with it.
	t.Run("the unmap", func(t *testing.T) {
		f := newKrbdFixture(t)
		clients := f.clients(t)
		k := heldKernel{kernel: f.n.k, unmaps: make(chan struct{}), on: make(chan struct{})}
		f.n.k = k
		first := make(chan error, 1)
		go func() { _, err := f.unstage(t); first <- err }()
		<-k.unmaps
		answer := pauseOSDs(t)
		tellThePause(t, f)
		close(k.on)
		if err := <-first; status.Code(err) != codes.Unavailable {
			t.Fatalf("Unstage whose unmap waits: %v, want Unavailable", err)
		}
		// Its client is not gone.
		eventually(t, "the mapping is off the kernel's list", func() bool { ms, err := f.n.mappingsOf(f.att()); return err == nil && len(ms) == 0 })
		f.unavailable(t, "whose unmap still waits")
		f.restart(t)
		f.unavailable(t, "whose unmap still waits, after a restart")
		other := make(chan error, 1)
		go func() { _, _, err := f.n.k.(*sysfsKernel).findDevice(mapSpec{}); other <- err }()
		select {
		case err := <-other:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("the lookup of another volume's device waits for the unmap")
		}
		answer()
		f.says(t, flushed, true, clients, "once the cluster answers")
		f.gone(t)
	})
	// The device closed with a request under way: a reader of the dm device's own,
	// as the kernel's writeback is one.
	t.Run("the drain", func(t *testing.T) {
		f := newKrbdFixture(t)
		writeDirect(t, f.dev, 3<<20) // Else nobody is asked for it.
		answer := pauseOSDs(t)
		knowsThePause(t, f)
		read := make(chan error, 1)
		go func() {
			d, err := os.Open(f.dev)
			if err == nil {
				_, err = d.ReadAt(make([]byte, 4096), 3<<20)
				_ = d.Close()
			}
			read <- err
		}()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			b, err := os.ReadFile(sysfsOf(t, f.dev) + "/inflight")
			if err != nil {
				t.Fatal(err)
			}
			if len(bytes.Fields(b)) == 2 && !bytes.Equal(bytes.Fields(b)[0], []byte("0")) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("no read under way: %s", b)
			}
		}
		start := time.Now()
		if err := f.n.dm.Suspend(dmName(f.att()), time.Second); !errors.Is(err, errUndrained) {
			t.Fatalf("Suspend with a request under way: %v, want errUndrained", err)
		}
		if took := time.Since(start); took < time.Second || took > 3*time.Second {
			t.Fatalf("Suspend gave up after %v, want 1s", took)
		}
		if info, err := f.n.dm.Info(dmName(f.att())); err != nil || info.Suspended {
			t.Fatalf("the device after the given-up suspend: %+v, %v; want it running", info, err)
		}
		answer()
		if err := <-read; err != nil {
			t.Fatalf("the read, once the cluster answers: %v", err)
		}
		f.says(t, flushed, true, f.clients(t), "once the cluster answers")
	})
}

// TestKrbdUnstageAfterAFence: by the provider, whose Fence deletes the client's
// user too.
func TestKrbdUnstageAfterAFence(t *testing.T) {
	f, _, vr := newProvidedFixture(t)
	c := cephtest.Shared(t)
	resp, err := f.n.Stage(t.Context(), f.req)
	if err != nil {
		t.Fatal(err)
	}
	f.dev = device(t, resp)
	if err := InitState(t.TempDir()); err == nil {
		t.Fatal("a host with a volume passes as new")
	}
	clients := f.clients(t)
	d := f.cached(t, pattern(1), 0)
	if _, err := vr.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 1, Reason: "Manual"}); err != nil {
		t.Fatal(err)
	}
	_ = d.Close()
	f.says(t, unsure, true, clients, "after the Fence")
	f.gone(t)
	// Its user is there, for that. Nobody maps the volume with it any more.
	if !c.UserExists(t, strings.Split(string(f.req.GetConnection().GetCredential()), ":")[0]) {
		t.Fatal("the Fence deleted the user")
	}
	again, _ := newPlugin(t)
	if resp, err := again.Stage(t.Context(), f.req); err == nil {
		t.Fatalf("the fenced credential maps the volume: %v", resp)
	}
}

// TestKrbdAFailedMapNeedsNoFence: the provider saw the client of a map that
// failed, and its host cannot name it. The host's word that no client is left
// releases the attachment, and nothing is blocklisted.
func TestKrbdAFailedMapNeedsNoFence(t *testing.T) {
	f, rt, vr := newProvidedFixture(t)
	c := cephtest.Shared(t)
	before := listed(t)
	unpublish := func(signed ...*corev1alpha1.SignedStatement) error {
		_, err := vr.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.att(), VolumeId: f.vol, Epoch: 1, Statements: signed})
		return err
	}
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(f.vol)
	img, err := rbd.OpenImage(ioctx, cephtest.Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	if err := img.LockAcquire(rbd.LockModeExclusive); err != nil {
		t.Fatal(err)
	}
	// Each Unpublish reads the monitors' sessions, and puts those it sees on record.
	stop, polled := make(chan struct{}), sync.WaitGroup{}
	polled.Go(func() {
		for {
			if err := unpublish(); eristatus.Reason(err) != eristatus.ReasonReleaseRequired {
				t.Errorf("Unpublish without a statement: %v", err)
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	})
	for range 20 {
		if _, err := f.n.Stage(t.Context(), f.req); err == nil {
			t.Error("the map did not fail")
		}
	}
	close(stop)
	polled.Wait()

	if !f.says(t, flushed, true, nil, "after failed Stages").GetNoClientLeft() {
		t.Fatal("the host does not say that no client is left")
	}
	signed, err := f.unstage(t)
	if err != nil {
		t.Fatal(err)
	}
	if err := unpublish(f.host.without(t, signed)); eristatus.Reason(err) != eristatus.ReasonReleaseRequired || !strings.Contains(err.Error(), "clients") {
		t.Fatalf("without that word the release is %v: the provider saw no client, and the test shows nothing", err)
	} else {
		t.Logf("FACT without that word: %v", err)
	}
	if err := unpublish(signed); err != nil {
		t.Fatalf("Unpublish with the host's word that no client is left: %v", err)
	}
	for entry := range listed(t) {
		if _, was := before[entry]; !was {
			t.Errorf("%s is blocklisted", entry)
		}
	}
	owed, _, err := rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range owed {
		if o.Volume == f.vol { // Other tests leave theirs.
			t.Errorf("an obligation is left: %+v", o)
		}
	}
}

// without is signed without the word that no client is left.
func (h *testHost) without(t *testing.T, signed *corev1alpha1.SignedStatement) *corev1alpha1.SignedStatement {
	t.Helper()
	st := &corev1alpha1.ReleaseStatement{}
	cert, err := os.ReadFile(h.certFile)
	key, kerr := os.ReadFile(h.keyFile)
	if err := errors.Join(err, kerr, proto.Unmarshal(signed.GetStatement(), st)); err != nil {
		t.Fatal(err)
	}
	st.NoClientLeft = false
	signer, err := statement.NewSigner(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	if signed, err = signer.Sign(st); err != nil {
		t.Fatal(err)
	}
	return signed
}

// newProvidedFixture is a host whose request to stage is of the real provider, on
// a volume of its own.
func newProvidedFixture(t *testing.T) (*krbdFixture, *rbdruntime.Runtime, volumeruntimev1alpha1.VolumeRuntimeClient) {
	t.Helper()
	requireKrbd(t)
	c := cephtest.Shared(t)
	host := newTestHost(t)
	host.incarnation = &corev1alpha1.HostIncarnation{Name: "h", Uid: "h-uid", Generation: "h-gen"} // eritest.Bind's.
	rt, err := rbdruntime.New(rbdruntime.Config{ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(), Log: slog.New(slog.DiscardHandler),
		CellCA: func(string) (*x509.CertPool, error) { return host.cell.Roots, nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
	f := &krbdFixture{unstageFixture: unstageFixture{host: host, dir: newStateDir(t)}, vol: newID("vol")}
	f.restart(t)
	if _, err := vr.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: f.vol, SizeBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	f.req = &volumepluginv1alpha1.StageRequest{AttachmentId: newID("att"), VolumeId: f.vol, Epoch: 1, Mode: active}
	pub, err := eritest.PublishBound(t.Context(), vr, &volumeruntimev1alpha1.PublishRequest{AttachmentId: f.att(), VolumeId: f.vol, Epoch: 1, Mode: active}, "h", eritest.HostAddr(t, c.MonHost))
	if err != nil {
		t.Fatal(err)
	}
	f.req.Connection = pub.GetConnection()
	return f, rt, vr
}

// reboot takes every device of the attachment away, as a reboot of the host does,
// with whatever was cached.
func (f *krbdFixture) reboot(t *testing.T) {
	t.Helper()
	rebootKrbd(t, f.n, f.att())
	n, err := New(Options{StateDir: f.dir, Log: slog.New(slog.DiscardHandler), CertFile: f.host.certFile, KeyFile: f.host.keyFile, bootID: func() (string, error) { return newID("boot"), nil }})
	if err != nil {
		t.Fatal(err)
	}
	f.n = n
}

func rebootKrbd(t *testing.T, n *Plugin, att string) {
	t.Helper()
	d := &dmState{Name: dmName(att), UUID: dmUUID(att)}
	if err := n.removeDevices(att, d); err != nil {
		t.Fatal(err)
	}
}

// TestKrbdReboot: the volume a reboot took away is UNSURE, and stays so when it
// is staged again. The device is unmapped here, which gives the image's lock back;
// a real reboot does not (TestKrbdStageAfterARealReboot).
func TestKrbdReboot(t *testing.T) {
	requireKrbd(t)
	f := newKrbdFixture(t)
	clients := f.clients(t)
	f.reboot(t)
	resp, err := f.n.Stage(t.Context(), f.req)
	if err != nil || device(t, resp) != f.dev {
		t.Fatalf("Stage after the reboot: %v, %v", resp, err)
	}
	clients = append(clients, f.clients(t)...)
	if len(clients) != 2 || clients[0] == clients[1] {
		t.Fatalf("clients %v, want two", clients)
	}
	f.says(t, unsure, false, clients, "after a reboot")
	f.gone(t)
}

// sysfsOf is the sysfs directory of the block device at path.
func sysfsOf(t testing.TB, path string) string {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("/sys/dev/block/%d:%d", unix.Major(st.Rdev), unix.Minor(st.Rdev))
}
