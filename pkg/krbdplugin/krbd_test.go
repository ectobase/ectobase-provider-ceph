// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/conformance"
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
	n, err := New(Options{StateDir: dir, Log: slog.New(slog.DiscardHandler)})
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

// stageReq is a Stage request for attachment att of vol, with a fresh user.
func stageReq(t testing.TB, vol, att string, epoch int64, mode corev1alpha1.GrantMode, readOnly bool) *volumepluginv1alpha1.StageRequest {
	t.Helper()
	c := cephtest.Shared(t)
	var key string
	if readOnly {
		key = c.NewReadOnlyUser(t, rbdconn.User(att), vol)
	} else {
		key = c.NewUser(t, rbdconn.User(att), vol)
	}
	conn := rbdconn.Connection{Pool: c.Pool, Namespace: vol, Image: cephtest.Image, MonHost: c.MonHost, FSID: c.FSID, Key: key}
	return &volumepluginv1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch, Mode: mode, Connection: conn.Proto(), ReadOnly: readOnly}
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
	if !strings.HasPrefix(path, "/dev/rbd") {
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
	m, ok, err := n.findUser(req.GetAttachmentId())
	if err != nil || !ok {
		t.Fatalf("the mapping: %v, %v", ok, err)
	}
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
	if m, ok, err := n.findUser(req.GetAttachmentId()); err != nil || !ok || !m.ReadOnly {
		t.Fatalf("the mapping: found %v, read-only %v, %v", ok, m.ReadOnly, err)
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
	conn.Key = c.NewReadOnlyUser(t, rbdconn.User(rw.GetAttachmentId())+"x", rw.GetVolumeId())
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
	if _, ok, _ := n.findUser(req.GetAttachmentId()); ok {
		t.Fatal("the mapping stayed")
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
	n2, err := New(Options{StateDir: dir, Log: slog.New(slog.NewTextHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "re-adopted the mapping") {
		t.Fatalf("the restart's log:\n%s", logs.String())
	}
	again, err := n2.Stage(t.Context(), req)
	if err != nil || device(t, again) != device(t, resp) {
		t.Fatalf("Stage after a restart: %v, %v; want %s", again, err, device(t, resp))
	}
	ms, _ := n2.k.Mappings()
	count := 0
	for _, m := range ms {
		if m.User == rbdconn.User(req.GetAttachmentId()) {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("%d mappings of the attachment", count)
	}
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
	pub, err := vr.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: active})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = vr.Unpublish(context.Background(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1})
	})
	n, _ := newPlugin(t)
	req := &volumepluginv1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: active, Connection: pub.GetConnection()}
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

func TestConformance(t *testing.T) {
	requireKrbd(t)
	c := cephtest.Shared(t)
	n, _ := newPlugin(t)
	var made sync.Map
	conformance.VolumePlugin(t, conformance.VolumePluginFixture{
		Dial: eritest.Dialer(eritest.Serve(t, n.Register)),
		NewConnection: func(t *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			if _, loaded := made.LoadOrStore(volumeID, true); !loaded {
				c.NewVolume(t, volumeID, 16<<20)
			}
			key := c.NewUser(t, rbdconn.User(attachmentID), volumeID)
			return rbdconn.Connection{Pool: c.Pool, Namespace: volumeID, Image: cephtest.Image, MonHost: c.MonHost, FSID: c.FSID, Key: key}.Proto()
		},
	})
}
