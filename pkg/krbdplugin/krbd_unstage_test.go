// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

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
	f := &krbdFixture{unstageFixture: unstageFixture{host: newTestHost(t), dir: t.TempDir()}, vol: newVolume(t, nil)}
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
func pauseOSDs(t *testing.T) (answer func()) {
	t.Helper()
	monCmd(t, map[string]any{"prefix": "osd set", "key": "pause"})
	answer = sync.OnceFunc(func() { monCmd(t, map[string]any{"prefix": "osd unset", "key": "pause"}) })
	t.Cleanup(answer)
	return answer
}

func blocklist(t *testing.T, f *krbdFixture) {
	t.Helper()
	_, addr := verifyDevice(t, f.dev, cephtest.Shared(t).Pool, f.vol, cephtest.Image)
	blocklistAddr(t, addr)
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

// TestKrbdUnstageWithoutAnAnswer: the cluster is out of reach: the device stays
// and is not suspended for long, whatever the plugin waits for, and once the
// cluster answers it is flushed.
func TestKrbdUnstageWithoutAnAnswer(t *testing.T) {
	requireKrbd(t)
	t.Run("the read", func(t *testing.T) {
		f := newKrbdFixture(t)
		clients := f.clients(t)
		answer := pauseOSDs(t)
		for range 2 {
			start := time.Now()
			f.unavailable(t, "while the cluster does not answer")
			t.Logf("Unavailable after %v", time.Since(start))
		}
		answer()
		f.says(t, flushed, true, clients, "once the cluster answers")
		f.gone(t)
	})
	// The device closed with a request under way: a reader of the dm device's own,
	// as the kernel's writeback is one.
	t.Run("the drain", func(t *testing.T) {
		f := newKrbdFixture(t)
		answer := pauseOSDs(t)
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
// user too; also once the client had to connect anew, which it cannot.
func TestKrbdUnstageAfterAFence(t *testing.T) {
	requireKrbd(t)
	c := cephtest.Shared(t)
	monCmd(t, map[string]any{"prefix": "config set", "who": "osd", "name": "osd_max_markdown_count", "value": "1000"})
	for _, reconnected := range []bool{false, true} {
		t.Run(fmt.Sprintf("reconnected %v", reconnected), func(t *testing.T) {
			rt, err := rbdruntime.New(rbdruntime.Config{ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(), Log: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(rt.Close)
			vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
			f := &krbdFixture{unstageFixture: unstageFixture{host: newTestHost(t), dir: t.TempDir()}, vol: newID("vol")}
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
			resp, err := f.n.Stage(t.Context(), f.req)
			if err != nil {
				t.Fatal(err)
			}
			f.dev = device(t, resp)
			clients := f.clients(t)
			d := f.cached(t, pattern(1), 0)
			if _, err := vr.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 1, Reason: "Manual"}); err != nil {
				t.Fatal(err)
			}
			if reconnected {
				reconnect(t)
			}
			closed := make(chan struct{})
			go func() { _ = d.Close(); close(closed) }()
			select {
			case <-closed:
			case <-time.After(10 * time.Second):
				t.Log("the close of the device, which writes the cache back, waits")
			}
			start := time.Now()
			signed, err := f.unstage(t)
			t.Logf("Unstage after %v: statement %v, %v", time.Since(start), signed != nil, err)
			if !reconnected || err == nil {
				f.says(t, unsure, true, clients, "after the Fence")
				f.gone(t)
				return
			}
			// The client is answered nothing any more: the device stays until the host
			// goes down, or an operator unmaps it by force.
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("Unstage of a client that is answered nothing: %v, want Unavailable", err)
			}
			forceUnmap(t, oneMapping(t, f.n, f.att()).ID)
			<-closed
			f.says(t, unsure, false, clients, "after the forced unmap")
			f.gone(t)
		})
	}
}

// forceUnmap removes mapping id though its device is open: its requests fail.
func forceUnmap(t *testing.T, id int) {
	t.Helper()
	if err := os.WriteFile("/sys/bus/rbd/remove_single_major", []byte(strconv.Itoa(id)+" force"), 0); err != nil {
		t.Fatalf("forcing the unmap of rbd%d: %v", id, err)
	}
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
// is staged again.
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
