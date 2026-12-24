// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/blockio"
	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// krbdEnv, set to 1 by the NixOS VM test (nix/vmtest/gotests.py), runs the
// tests that map with the real kernel, as root, against the VM cluster
// (cephtest.ConfEnv).
const krbdEnv = "ECTOBASE_KRBD_TEST"

func TestMain(m *testing.M) {
	if dev := os.Getenv(uringEnv); dev != "" {
		fmt.Fprintln(os.Stderr, uringWriter(dev))
		os.Exit(1)
	}
	if of := os.Getenv(unstagerEnv); of != "" {
		fmt.Fprintln(os.Stderr, unstager(of))
		os.Exit(1)
	}
	if os.Getenv(krbdEnv) == "1" {
		os.Exit(cephtest.Run(m))
	}
	os.Exit(m.Run())
}

func requireKrbd(t testing.TB) {
	t.Helper()
	if os.Getenv(krbdEnv) != "1" {
		t.Skip("krbd needs root and the rbd module: run in the NixOS VM tests (make test-vm)")
	}
}

// newPlugin is a Plugin on the real kernel, its state in a fresh directory.
func newPlugin(t testing.TB) (*Plugin, string) {
	t.Helper()
	dir := t.TempDir()
	n, err := New(Options{StateDir: dir, RunDir: runDir(dir), Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	return n, dir
}

// newVolume creates a 16 MiB test volume holding data at its start.
func newVolume(t testing.TB, data []byte) string {
	t.Helper()
	c := cephtest.Shared(t)
	vol := newID("vol")
	c.NewVolume(t, vol, 16<<20)
	if data != nil {
		c.WriteImage(t, vol, data)
	}
	return vol
}

// ownAddress is an address for the clients of one credential, as the provider makes them up.
func ownAddress() netip.Addr {
	n := rand.Uint32()
	return netip.AddrFrom4([4]byte{240 | byte(n>>24), byte(n >> 16), byte(n >> 8), byte(n)})
}

// stageReq is a Stage request for attachment att of vol, with a fresh user.
func stageReq(t testing.TB, vol, att string, epoch int64, mode corev1alpha1.GrantMode, readOnly bool) *volumepluginv1alpha1.StageRequest {
	t.Helper()
	c := cephtest.Shared(t)
	var key string
	if readOnly {
		key = c.NewReadOnlyUser(t, rbdconn.User(att, 1), vol)
	} else {
		key = c.NewUser(t, rbdconn.User(att, 1), vol)
	}
	conn := rbdconn.Connection{Pool: c.Pool, Namespace: vol, Image: cephtest.Image, MonHost: c.MonHost, FSID: c.FSID, User: rbdconn.User(att, 1), Key: key, Address: ownAddress()}
	return &volumepluginv1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch, Mode: mode, Host: eritest.Incarnation("h"), Connection: conn.Proto(), ReadOnly: readOnly}
}

// unstageLater unstages req's attachment when the test ends, before its
// user and volume are removed.
func unstageLater(t testing.TB, n *Plugin, req *volumepluginv1alpha1.StageRequest) {
	t.Cleanup(func() {
		_, err := n.Unstage(context.Background(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch()})
		if err != nil {
			t.Errorf("unstaging %s: %v", req.GetAttachmentId(), err)
		}
	})
}

func openDev(t testing.TB, path string, readOnly bool) *blockio.Device {
	t.Helper()
	d, err := blockio.Open(path, readOnly)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

// liveCephKeys returns the lines of /proc/keys of "ceph" keys not
// invalidated. The ceph key type has no describe: /proc/keys shows no
// description of a ceph key, so its type tells it.
func liveCephKeys(t testing.TB) []string {
	t.Helper()
	b, err := os.ReadFile("/proc/keys")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		// id flags usage timeout perm uid gid type [description]
		if f := strings.Fields(l); len(f) > 7 && f[7] == "ceph" && !strings.ContainsRune(f[1], 'i') {
			out = append(out, l)
		}
	}
	return out
}

func pattern(seed byte) []byte {
	return bytes.Repeat([]byte{seed, 'e', 'c', 't', 'o'}, 64<<10/5+1)[:64<<10]
}

func TestKrbdStage(t *testing.T) {
	requireKrbd(t)
	n, _ := newPlugin(t)
	vol := newVolume(t, pattern(1))
	req := stageReq(t, vol, newID("att"), 1, active, false)
	unstageLater(t, n, req)
	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	path := device(t, resp)
	if path != "/dev/mapper/"+dmName(req.GetAttachmentId()) {
		t.Fatalf("device %s", path)
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the device: %v, %v; want mode 0600", fi.Mode(), err)
	}
	d := openDev(t, path, false)
	got := make([]byte, 64<<10)
	if _, err := d.ReadAt(got, 0); err != nil || !bytes.Equal(got, pattern(1)) {
		t.Fatalf("reading the volume through %s: %v", path, err)
	}
	if _, err := d.WriteAt(pattern(2), 1<<20); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ReadAt(got, 1<<20); err != nil || !bytes.Equal(got, pattern(2)) {
		t.Fatalf("reading back: %v", err)
	}
	// The key is in no keyring and in no sysfs file.
	if keys := liveCephKeys(t); len(keys) > 0 {
		t.Fatalf("a key stayed in a keyring:\n%s", strings.Join(keys, "\n"))
	}
	conn, _ := rbdconn.Parse(req.GetConnection())
	m := oneMapping(t, n, req.GetAttachmentId())
	config, _ := os.ReadFile("/sys/bus/rbd/devices/" + strconv.Itoa(m.ID) + "/config_info")
	if strings.Contains(string(config), conn.Key) || !strings.Contains(string(config), "noshare") {
		t.Fatalf("config_info: %s", config)
	}
}

// TestKrbdConcurrentStagesLeaveNoKey stages attachments in parallel while
// busy goroutines hold every P: a goroutine back from the add's long write
// then waits for a P on another OS thread. Every mapping is made, and no
// key is left in a keyring (a key in one thread's keyring is neither
// found nor invalidated from another).
func TestKrbdConcurrentStagesLeaveNoKey(t *testing.T) {
	requireKrbd(t)
	procs := max(4, runtime.NumCPU())
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
	// Idle OS threads, made before this test's keys: a keyring made on
	// one thread later is not theirs.
	var idle sync.WaitGroup
	for range 4 * procs {
		idle.Go(func() {
			runtime.LockOSThread()
			time.Sleep(10 * time.Millisecond)
			runtime.UnlockOSThread()
		})
	}
	idle.Wait()
	n, _ := newPlugin(t)
	const count = 8
	reqs := make([]*volumepluginv1alpha1.StageRequest, count)
	for i := range reqs {
		reqs[i] = stageReq(t, newVolume(t, nil), newID("att"), 1, active, false)
		unstageLater(t, n, reqs[i])
	}
	var stop atomic.Bool
	var busy sync.WaitGroup
	for range procs {
		busy.Go(func() {
			for spins := 0; !stop.Load(); spins++ {
			}
		})
	}
	errs := make([]error, count)
	var wg sync.WaitGroup
	for i, req := range reqs {
		wg.Go(func() { _, errs[i] = n.Stage(t.Context(), req) })
	}
	wg.Wait()
	stop.Store(true)
	busy.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("staging %s: %v", reqs[i].GetAttachmentId(), err)
		}
	}
	if keys := liveCephKeys(t); len(keys) > 0 {
		t.Fatalf("a key stayed in a keyring:\n%s", strings.Join(keys, "\n"))
	}
}

func TestKrbdReadOnly(t *testing.T) {
	requireKrbd(t)
	n, _ := newPlugin(t)
	vol := newVolume(t, pattern(3))
	req := stageReq(t, vol, newID("att"), 1, active, true)
	unstageLater(t, n, req)
	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	// sysfs tells the mapping's ro (config_info), so it is adopted as
	// read-only only.
	if m := oneMapping(t, n, req.GetAttachmentId()); !m.ReadOnly {
		t.Fatalf("the mapping %+v is not read-only", m)
	}
	got := make([]byte, 64<<10)
	if _, err := openDev(t, device(t, resp), true).ReadAt(got, 0); err != nil || !bytes.Equal(got, pattern(3)) {
		t.Fatalf("reading a read-only staging: %v", err)
	}
	// The kernel opens it for writing, and refuses the write.
	if _, err := openDev(t, device(t, resp), false).WriteAt(pattern(4), 0); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("writing to a read-only staging: %v, want EPERM", err)
	}
	// A read-write staging with a read-only key fails to map.
	rw := stageReq(t, newVolume(t, nil), newID("att"), 1, active, false)
	c := cephtest.Shared(t)
	conn, _ := rbdconn.Parse(rw.GetConnection())
	conn.Key = c.NewReadOnlyUser(t, rbdconn.User(rw.GetAttachmentId(), 1)+"x", rw.GetVolumeId())
	rw.Connection = conn.Proto()
	if _, err := n.Stage(t.Context(), rw); status.Code(err) != codes.Unavailable {
		t.Fatalf("a read-write staging with a wrong key: %v, want Unavailable", err)
	}
}

func TestKrbdUnstageOfAnOpenDevice(t *testing.T) {
	requireKrbd(t)
	n, _ := newPlugin(t)
	req := stageReq(t, newVolume(t, nil), newID("att"), 1, active, false)
	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	d, err := blockio.Open(device(t, resp), false)
	if err != nil {
		t.Fatal(err)
	}
	un := &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: 1}
	if _, err := n.Unstage(t.Context(), un); status.Code(err) != codes.Unavailable {
		t.Fatalf("Unstage of an open device: %v, want Unavailable", err)
	}
	_ = d.Close()
	if _, err := n.Unstage(t.Context(), un); err != nil {
		t.Fatal(err)
	}
	if ms, err := n.mappingsOf(req.GetAttachmentId()); err != nil || len(ms) != 0 {
		t.Fatalf("the mapping stayed: %v, %v", ms, err)
	}
}

func TestKrbdRestartReadopts(t *testing.T) {
	requireKrbd(t)
	n, dir := newPlugin(t)
	req := stageReq(t, newVolume(t, nil), newID("att"), 1, active, false)
	unstageLater(t, n, req)
	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	n2, err := New(Options{StateDir: dir, RunDir: runDir(dir), Log: slog.New(slog.NewTextHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "found a staging's device") {
		t.Fatalf("the restart's log:\n%s", logs.String())
	}
	again, err := n2.Stage(t.Context(), req)
	if err != nil || device(t, again) != device(t, resp) {
		t.Fatalf("Stage after a restart: %v, %v; want %s", again, err, device(t, resp))
	}
	oneMapping(t, n2, req.GetAttachmentId())
}

// oneMapping is the only mapping of attachment att.
func oneMapping(t testing.TB, n *Plugin, att string) mapping {
	t.Helper()
	ms, err := n.mappingsOf(att)
	if err != nil || len(ms) != 1 {
		t.Fatalf("the mappings of %s: %+v, %v; want one", att, ms, err)
	}
	return ms[0]
}

func TestKrbdUnsupportedFeature(t *testing.T) {
	requireKrbd(t)
	c := cephtest.Shared(t)
	vol := newVolume(t, nil)
	// A second image in the volume's namespace, with journaling, named as
	// the attachment's caps allow: the volume's image is replaced.
	conn := c.Admin(t)
	ioctx, err := conn.OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(vol)
	if err := rbd.RemoveImage(ioctx, cephtest.Image); err != nil {
		t.Fatal(err)
	}
	opts := rbd.NewRbdImageOptions()
	defer opts.Destroy()
	if err := opts.SetUint64(rbd.ImageOptionFeatures, rbd.FeatureLayering|rbd.FeatureExclusiveLock|rbd.FeatureJournaling); err != nil {
		t.Fatal(err)
	}
	if err := rbd.CreateImage(ioctx, cephtest.Image, 16<<20, opts); err != nil {
		t.Fatal(err)
	}
	n, _ := newPlugin(t)
	req := stageReq(t, vol, newID("att"), 1, active, false)
	if _, err := n.Stage(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Stage of a journaling image: %v, want FailedPrecondition", err)
	}
}

// noAES256KEnv, set to 1 by the NixOS VM test of a kernel without aes256k
// keys (nix/vmtest/krbd-6-12.py), runs TestKrbdOldKernelRefusesAES256K.
const noAES256KEnv = "ECTOBASE_KRBD_NO_AES256K"

// TestKrbdOldKernelRefusesAES256K: on a kernel whose libceph predates
// aes256k keys, Stage with one (the cluster's preferred type) is
// FAILED_PRECONDITION naming the cause and the volumeprovider's
// --attachment-key-type, and leaves no key in a keyring.
func TestKrbdOldKernelRefusesAES256K(t *testing.T) {
	requireKrbd(t)
	if os.Getenv(noAES256KEnv) != "1" {
		t.Skip("the kernel maps with aes256k keys (the other tests do): " + noAES256KEnv + " is for one that cannot")
	}
	n, _ := newPlugin(t)
	vol := newVolume(t, nil)
	req := stageReq(t, vol, newID("att"), 1, active, false)
	conn, _ := rbdconn.Parse(req.GetConnection())
	raw, _ := base64.StdEncoding.DecodeString(conn.Key)
	if typ, _, _ := rbdconn.KeyType(raw); typ != rbdconn.KeyTypeAES256K {
		t.Fatalf("the test user's key is of type %d, not aes256k: the monitors prefer another", typ)
	}
	_, err := n.Stage(t.Context(), req)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "--attachment-key-type=aes") {
		t.Fatalf("Stage with an aes256k key: %v; want FailedPrecondition naming --attachment-key-type=aes", err)
	}
	t.Logf("Stage with an aes256k key: %v", err)
	if keys := liveCephKeys(t); len(keys) > 0 {
		t.Fatalf("a key stayed in a keyring:\n%s", strings.Join(keys, "\n"))
	}
}

func TestKrbdFenceCutsOffTheClient(t *testing.T) {
	requireKrbd(t)
	c := cephtest.Shared(t)
	rt, err := rbdruntime.New(rbdruntime.Config{ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(), Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
	ctx := t.Context()
	vol, att := newID("vol"), newID("att")
	if _, err := vr.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: vol, SizeBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = vr.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
	})
	pub, err := eritest.PublishBound(ctx, vr, &volumeruntimev1alpha1.PublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: active}, "host-A", eritest.HostAddr(t, c.MonHost))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = vr.Unpublish(context.Background(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1})
	})
	n, _ := newPlugin(t)
	req := &volumepluginv1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: active, Host: eritest.Incarnation("h"), Connection: pub.GetConnection()}
	unstageLater(t, n, req)
	resp, err := n.Stage(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	d := openDev(t, device(t, resp), false)
	if _, err := d.WriteAt(pattern(4), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := vr.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: 1, Reason: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.WriteAt(pattern(5), 0); err == nil {
		t.Fatal("the fenced kernel client still writes")
	}
}

// undrainedMapper is device-mapper with a device whose requests stay without an
// answer.
type undrainedMapper struct {
	devMapper
	undrained atomic.Bool
}

func (m *undrainedMapper) Suspend(name string, timeout time.Duration) error {
	if m.undrained.Load() {
		return errUndrained
	}
	return m.devMapper.Suspend(name, timeout)
}

// lossyKernel is the kernel with a flush that reports what it could not write back.
type lossyKernel struct {
	kernel
	lose atomic.Bool
}

func (k *lossyKernel) Flush(dev string) error {
	if err := k.kernel.Flush(dev); err != nil || !k.lose.Load() {
		return err
	}
	return syscall.EIO
}

func TestConformance(t *testing.T) {
	requireKrbd(t)
	c := cephtest.Shared(t)
	host, dir, boot, dm := newTestHost(t), t.TempDir(), "boot-0", &undrainedMapper{devMapper: &ioctlMapper{dev: "/dev", mknod: mknod}}
	var n *Plugin
	var conn grpc.ClientConnInterface
	unpause := func() {} // Ends the pause of HangFlush, if one is on.
	var lose *lossyKernel
	start := func(*testing.T) { // Its rows' own tests end before the next row.
		var err error
		if n, err = New(Options{StateDir: dir, RunDir: runDir(dir), Log: slog.New(slog.DiscardHandler), CertFile: host.certFile, KeyFile: host.keyFile,
			dm: dm, bootID: func() (string, error) { return boot, nil }, drainTimeout: 3 * time.Second}); err != nil {
			t.Fatal(err)
		}
		lose = &lossyKernel{kernel: n.k}
		n.k = lose
		conn = eritest.Serve(t, n.Register)
	}
	start(t)
	var made, attachments sync.Map
	conformance.VolumePlugin(t, conformance.VolumePluginFixture{
		Dial:        func(*testing.T) grpc.ClientConnInterface { return conn },
		BootID:      func(*testing.T) string { return boot },
		LoseRecords: func(t *testing.T) func() { return loseRecords(t, dir, func() { start(t) }) },
		Statements: &conformance.StatementFixture{
			Roots: host.cell.Roots, Host: host.incarnation,
			Restart: start,
			// The devices of the whole host go, also those that the plugin knows nothing
			// of any more, and its boot id is another.
			Reboot: func(t *testing.T) {
				unpause() // The devices go by an unmap here, which waits for Ceph.
				attachments.Range(func(att, _ any) bool {
					rebootKrbd(t, n, att.(string))
					return true
				})
				boot = newID("boot")
				start(t)
			},
			FailFlush: func(t *testing.T, _ string) func() { return pauseOSDs(t) },
			// Made up: Ceph refuses no write of a client that it serves.
			LoseFlush: func(*testing.T, string) func() {
				lose.lose.Store(true)
				return func() { lose.lose.Store(false) }
			},
			HangFlush: func(t *testing.T, _ string) (<-chan struct{}, func()) {
				unpause = pauseOSDs(t)
				return nil, unpause
			},
			CutOff: func(t *testing.T, att string, answered bool) {
				m := oneMapping(t, n, att)
				blocklistAddr(t, m.ClientAddr)
				readImage(t, m.Namespace, 0) // As in blocklist: the OSDs know it then.
				// krbd answers every request of a client that is cut off: a device
				// that does not is made up.
				dm.undrained.Store(!answered)
				t.Cleanup(func() { dm.undrained.Store(false) })
			},
		},
		NewConnection: func(t *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			if _, loaded := made.LoadOrStore(volumeID, true); !loaded {
				c.NewVolume(t, volumeID, 16<<20)
			}
			attachments.Store(attachmentID, true)
			key := c.NewUser(t, rbdconn.User(attachmentID, 1), volumeID)
			return rbdconn.Connection{Pool: c.Pool, Namespace: volumeID, Image: cephtest.Image, MonHost: c.MonHost, FSID: c.FSID, User: rbdconn.User(attachmentID, 1), Key: key, Address: ownAddress()}.Proto()
		},
	})
}

// fencedClientWait is how long TestKrbdFencedClientStaysCutOff waits after
// the Fence: past the expiry of a fence entry added for a short time (a
// mutation that reintroduces an expiring fence adds it for 20 s), and the
// monitors' tick (5 s) that drops an expired entry.
const fencedClientWait = 45 * time.Second

// TestKrbdFencedClientStaysCutOff: a fenced krbd client, which has no
// blocklist latch, writes nothing after its fence entry would have
// expired, after a reconnection (its OSD marked down and back up), nor
// after the provider was stopped for that time and restarted. An entry
// removed out of band is a data-integrity incident, reported and
// reinstalled, and open until acknowledged; its volume refused new access
// until resolved, after that. The release on evidence (the
// device unmapped) removes it.
func TestKrbdFencedClientStaysCutOff(t *testing.T) {
	requireKrbd(t)
	// Each run marks osd.0 down twice (reconnect); past
	// osd_max_markdown_count (5) in 10 min, the OSD shuts itself down.
	monCmd(t, map[string]any{"prefix": "config set", "who": "osd", "name": "osd_max_markdown_count", "value": "1000"})
	for _, reason := range []string{"Manual", "Migration", "HostLost"} {
		t.Run(reason, func(t *testing.T) { fencedClientStaysCutOff(t, reason) })
	}
}

// fencedClientStaysCutOff is TestKrbdFencedClientStaysCutOff for a Fence
// of reason.
func fencedClientStaysCutOff(t *testing.T, reason string) {
	c := cephtest.Shared(t)
	hostB := newTestHost(t)
	hostB.incarnation = eritest.Incarnation("host-B")
	hostB.issue(t)
	cfg := rbdruntime.Config{ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(), Log: slog.New(slog.DiscardHandler),
		CellCA: func(string) (*x509.CertPool, error) { return hostB.cell.Roots, nil }}
	rt, err := rbdruntime.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
	ctx := t.Context()
	vol, att := newID("vol"), newID("att")
	if _, err := vr.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: vol, SizeBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	pub, err := eritest.PublishBound(ctx, vr, &volumeruntimev1alpha1.PublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: active}, "host-A", eritest.HostAddr(t, c.MonHost))
	if err != nil {
		t.Fatal(err)
	}
	n, _ := newPlugin(t)
	req := &volumepluginv1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: active, Host: eritest.Incarnation("h"), Connection: pub.GetConnection()}
	resp, err := n.Stage(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	// Unmapped, should the test fail first (a second Unstage is a no-op).
	t.Cleanup(func() {
		_, _ = n.Unstage(context.Background(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1})
	})
	path := device(t, resp)
	devID, addr := verifyDevice(t, path, c.Pool, vol, cephtest.Image)
	addr, _, _ = strings.Cut(addr, "/")
	addr += "/0" // Its entry: every client that states the address.
	d := openDev(t, path, false)
	if _, err := d.WriteAt(pattern(1), 0); err != nil {
		t.Fatal(err)
	}

	if _, err := vr.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: 1, Reason: reason}); err != nil {
		t.Fatal(err)
	}
	// A fenced client's write fails, or, once it has no OSD map to send it
	// with (its user is gone, so it gets none), waits: either way it must
	// not land, then or later (checked again after the unmap).
	var pending sync.WaitGroup
	stuck := false
	tryWrite := func(data []byte, off int64) (error, bool) {
		done := make(chan error, 1)
		pending.Go(func() {
			_, err := d.WriteAt(data, off)
			done <- err
		})
		select {
		case err := <-done:
			return err, true
		case <-time.After(20 * time.Second):
			stuck = true
			return nil, false
		}
	}
	var tried []int64
	noWrite := func(when string, off int64) {
		t.Helper()
		tried = append(tried, off)
		err, returned := tryWrite(pattern(9), off)
		if returned && err == nil {
			t.Fatalf("the fenced kernel client wrote %s", when)
		}
		if !returned {
			t.Logf("the fenced kernel client's write %s waits", when)
		}
		if got := readImage(t, vol, off); bytes.Equal(got, pattern(9)) {
			t.Fatalf("a write of the fenced kernel client landed %s", when)
		}
	}
	noWrite("after the Fence", 1<<20)
	// The provider is down for longer than an expiring entry would last.
	rt.Close()
	t.Logf("waiting %v, past a short fence entry's expiry", fencedClientWait)
	time.Sleep(fencedClientWait)
	reconnect(t)
	noWrite("after its entry's old expiry and a reconnection", 2<<20)

	incidents := make(chan rbdruntime.FenceIncident, 4)
	cfg.FenceIncident = func(i rbdruntime.FenceIncident) { incidents <- i }
	rt2, err := rbdruntime.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt2.Close()
	vr2 := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt2.Register))
	if until, ok := listed(t)[addr]; !ok || until.Unix() != math.MaxUint32 {
		t.Fatalf("the client's entry %s after the restart: until %v (%v), want 2106-02-07T06:28:15Z", addr, until, ok)
	}
	noWrite("after the provider's restart", 3<<20)

	// Removed out of band: an incident. The kernel client may write
	// meanwhile; that is why it is one.
	monCmd(t, map[string]any{"prefix": "osd blocklist", "blocklistop": "rm", "addr": addr})
	reconnect(t)
	werr, returned := tryWrite(pattern(5), 4<<20)
	t.Logf("the kernel client's write while its entry was removed: returned %v, %v (landed: %v)", returned, werr, bytes.Equal(readImage(t, vol, 4<<20), pattern(5)))
	// A new writer is refused (non-transient) while the fenced client's
	// entry is not listed until 2106: its AuthorizeHost checks the blocklist
	// itself, and finds the incident before the audit does. It stays
	// refused while the incident is open.
	next := newID("att")
	nextReq := &volumeruntimev1alpha1.PublishRequest{AttachmentId: next, VolumeId: vol, Epoch: 2, Mode: active}
	for _, when := range []string{"while the entry is removed", "while the incident is open"} {
		if _, err := eritest.PublishBound(ctx, vr2, nextReq, "host-B", eritest.HostAddr(t, c.MonHost)); eristatus.Reason(err) != eristatus.ReasonIntegrityIncident {
			t.Fatalf("a new writer's authorization %s: %v, want it refused (INTEGRITY_INCIDENT)", when, err)
		}
	}
	select {
	case i := <-incidents:
		if i.Kind != rbdruntime.IncidentMissing || !i.Reinstalled || !strings.Contains(i.Message(), "cannot prove") {
			t.Fatalf("incident %+v", i)
		}
	case <-time.After(time.Minute):
		t.Fatal("no incident for the entry removed out of band")
	}
	reconnect(t)
	noWrite("after the incident's reinstall", 5<<20)
	// The incident stays open, FenceIntegrityHealthy False, after the
	// reinstall, until an operator acknowledges it.
	fi, err := rt2.FenceIntegrity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Healthy || len(fi.Open) == 0 {
		t.Fatalf("FenceIntegrity after the reinstall %+v, want False", fi)
	}
	var open []string
	for _, i := range fi.Open {
		open = append(open, i.ID)
	}
	if _, err := rt2.AcknowledgeIncident(ctx, open, "data checked by the test"); err != nil {
		t.Fatal(err)
	}
	if fi, err = rt2.FenceIntegrity(ctx); err != nil || !fi.Healthy {
		t.Fatalf("FenceIntegrity after the acknowledgement %+v, %v; want True", fi, err)
	}
	// The fence acknowledgement restores the exclusion, not the volume's
	// data: the volume stays refused new access until it is resolved.
	if _, err := eritest.PublishBound(ctx, vr2, nextReq, "host-B", eritest.HostAddr(t, c.MonHost)); eristatus.Reason(err) != eristatus.ReasonIntegrityIncident || !strings.Contains(err.Error(), rbdruntime.ReasonVolumeIntegrityUnresolved) {
		t.Fatalf("a new writer's authorization after the fence acknowledgement: %v, want it refused (%s)", err, rbdruntime.ReasonVolumeIntegrityUnresolved)
	}
	vi, err := rt2.VolumeIntegrity(ctx, vol)
	if err != nil || vi.Healthy || len(vi.Incidents) == 0 {
		t.Fatalf("VolumeIntegrity after the fence acknowledgement %+v, %v; want False", vi, err)
	}
	for _, id := range vi.Incidents {
		if _, err := rt2.ResolveVolumeIntegrity(ctx, rbdruntime.VolumeResolve{Incident: id, Volumes: []string{vol}, By: "the test", Note: "data checked by the test"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := eritest.PublishBound(ctx, vr2, nextReq, "host-B", eritest.HostAddr(t, c.MonHost)); err != nil {
		t.Fatalf("the new writer's authorization after the acknowledgement and the volume's resolution: %v", err)
	}
	onB := &krbdFixture{unstageFixture: unstageFixture{host: hostB, dir: t.TempDir(), req: &volumepluginv1alpha1.StageRequest{AttachmentId: next, VolumeId: vol, Epoch: 2}}, vol: vol}
	onB.restart(t)
	signed, err := onB.unstage(t)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt2.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: next, VolumeId: vol, Epoch: 2, Statements: []*corev1alpha1.SignedStatement{signed}}); err != nil {
		t.Fatal(err)
	}

	// The release on evidence: the device unmapped, the user gone. A
	// write still waiting holds the device: the unmap is forced, which
	// fails it (the device checked again first).
	if stuck {
		if again, _ := verifyDevice(t, path, c.Pool, vol, cephtest.Image); again != devID {
			t.Fatalf("%s is rbd%s now, not rbd%s", path, again, devID)
		}
		if err := os.WriteFile("/sys/bus/rbd/remove_single_major", []byte(devID+" force"), 0); err != nil {
			t.Fatalf("forcing the unmap of rbd%s: %v", devID, err)
		}
	}
	pending.Wait()
	_ = d.Close()
	for _, off := range tried {
		if bytes.Equal(readImage(t, vol, off), pattern(9)) {
			t.Fatalf("a write of the fenced kernel client at %d landed late", off)
		}
	}
	if _, err := n.Unstage(ctx, &volumepluginv1alpha1.UnstageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	obs, seq, err := rt2.FenceObligations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, o := range obs {
		if o.Volume == vol {
			ids = append(ids, o.ID)
		}
	}
	if _, err := rt2.ReleaseFence(ctx, rbdruntime.FenceRelease{Obligations: ids, AsOf: seq, Evidence: rbdruntime.EvidenceUnmapped, Note: "unmapped by the test"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := listed(t)[addr]; ok {
		t.Fatalf("the released entry %s is still listed", addr)
	}
}

// verifyDevice checks that the block device at path is krbd's mapping of
// pool/ns/image, or a dm device over that alone, from sysfs, before the test
// writes to it, and returns the mapping's device id (N of /dev/rbdN) and its
// client's address (ip:port/nonce).
func verifyDevice(t testing.TB, path, pool, ns, image string) (string, string) {
	t.Helper()
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(path, "/dev/mapper/") {
		var st unix.Stat_t
		if err := unix.Stat(path, &st); err != nil {
			t.Fatal(err)
		}
		under, err := filepath.Glob(fmt.Sprintf("/sys/dev/block/%d:%d/slaves/*", unix.Major(st.Rdev), unix.Minor(st.Rdev)))
		if err != nil || len(under) != 1 {
			t.Fatalf("%s is over %v, %v; want one mapping", path, under, err)
		}
		real = "/dev/" + filepath.Base(under[0])
	}
	id, ok := strings.CutPrefix(real, "/dev/rbd")
	if _, err := strconv.Atoi(id); !ok || err != nil {
		t.Fatalf("%s is %s, not a krbd device", path, real)
	}
	sys := func(f string) string {
		b, err := os.ReadFile("/sys/bus/rbd/devices/" + id + "/" + f)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(b))
	}
	if got := [3]string{sys("pool"), sys("pool_ns"), sys("name")}; got != [3]string{pool, ns, image} {
		t.Fatalf("%s maps %v, want %s/%s/%s: refusing to write to it", real, got, pool, ns, image)
	}
	return id, sys("client_addr")
}

// reconnect marks osd.0 down: it says it is alive and comes back up, and
// every client opens a new connection to it. It returns once osd.0 is up.
func reconnect(t testing.TB) {
	t.Helper()
	monCmd(t, map[string]any{"prefix": "osd down", "ids": []string{"0"}})
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		out, info, err := cephtest.Shared(t).Admin(t).MonCommand([]byte(`{"prefix":"osd dump","format":"json"}`))
		if err != nil {
			t.Fatalf("osd dump: %v (%s)", err, info)
		}
		var dump struct {
			OSDs []struct {
				OSD int `json:"osd"`
				Up  int `json:"up"`
			} `json:"osds"`
		}
		if err := json.Unmarshal(out, &dump); err != nil {
			t.Fatal(err)
		}
		if len(dump.OSDs) > 0 && dump.OSDs[0].Up == 1 {
			time.Sleep(2 * time.Second)
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatal("osd.0 did not come back up")
}

// readImage reads 64 KiB of volume vol's image at off, as the admin.
func readImage(t testing.TB, vol string, off int64) []byte {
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
	got := make([]byte, 64<<10)
	if _, err := img.ReadAt(got, off); err != nil {
		t.Fatal(err)
	}
	return got
}

// listed returns the OSD blocklist's addresses with their expiries.
func listed(t testing.TB) map[string]time.Time {
	t.Helper()
	out, info, err := cephtest.Shared(t).Admin(t).MonCommand([]byte(`{"prefix":"osd blocklist ls","format":"json"}`))
	if err != nil {
		t.Fatalf("osd blocklist ls: %v (%s)", err, info)
	}
	var entries []struct {
		Addr  string `json:"addr"`
		Until string `json:"until"`
	}
	if err := json.NewDecoder(bytes.NewReader(out)).Decode(&entries); err != nil {
		t.Fatal(err)
	}
	all := map[string]time.Time{}
	for _, e := range entries {
		until, err := time.Parse("2006-01-02T15:04:05.999999-0700", e.Until)
		if err != nil {
			t.Fatal(err)
		}
		all[e.Addr] = until
	}
	return all
}

func monCmd(t testing.TB, cmd map[string]any) {
	t.Helper()
	b, _ := json.Marshal(cmd)
	admin, err := cephtest.Shared(t).Connect() // Not Admin: this is called often.
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Shutdown()
	if _, info, err := admin.MonCommand(b); err != nil {
		t.Fatalf("%v: %v (%s)", cmd, err, info)
	}
}
