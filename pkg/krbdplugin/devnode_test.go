// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"encoding/base64"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// mknodCall is one call of a fake mknod.
type mknodCall struct {
	path string
	mode uint32
	dev  uint64
}

// devNodeKernel is a sysfsKernel on a fake rbd bus and /dev in temporary
// directories, whose mknod makes a regular file and records the call. The
// bus has mapping id of spec, block device major:minor.
type devNodeKernel struct {
	*sysfsKernel
	mu    sync.Mutex
	calls []mknodCall
}

func newDevNodeKernel(t *testing.T, id int, s mapSpec, major, minor int) *devNodeKernel {
	t.Helper()
	bus, dev := t.TempDir(), t.TempDir()
	for _, f := range []string{"add_single_major", "remove_single_major"} {
		if err := os.WriteFile(filepath.Join(bus, f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	add, err := addString(s, "k", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	d := filepath.Join(bus, "devices", strconv.Itoa(id))
	if err := os.MkdirAll(d, 0o700); err != nil {
		t.Fatal(err)
	}
	for f, v := range map[string]string{
		"pool": s.Conn.Pool, "pool_ns": s.Conn.Namespace, "name": s.Conn.Image, "config_info": add,
		"major": strconv.Itoa(major) + "\n", "minor": strconv.Itoa(minor) + "\n",
	} {
		if err := os.WriteFile(filepath.Join(d, f), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	k := &devNodeKernel{}
	k.sysfsKernel = &sysfsKernel{bus: bus, dev: dev, mapTimeout: 5 * time.Second, nodeGrace: 50 * time.Millisecond, log: slog.Default(),
		mknod: func(path string, mode uint32, dev uint64) error {
			k.mu.Lock()
			k.calls = append(k.calls, mknodCall{path, mode, dev})
			k.mu.Unlock()
			return os.WriteFile(path, nil, 0o600)
		}}
	return k
}

func (k *devNodeKernel) mknods() []mknodCall {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]mknodCall(nil), k.calls...)
}

func devNodeSpec() mapSpec {
	return mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "[v2:192.0.2.1:3300]",
		Key: base64.StdEncoding.EncodeToString([]byte("secret"))}, User: "ecto-a"}
}

// A /dev that is no devtmpfs (a container's tmpfs, as in a kind node)
// never gets /dev/rbd<N>: after the grace, awaitDevice (Map, once the
// mapping is added) makes the node from sysfs's major:minor, a block
// device of mode 0600 (share sets the group's).
func TestMapMakesAMissingDeviceNode(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	start := time.Now()
	id, err := k.awaitDevice(t.Context(), devNodeSpec(), time.Now().Add(k.mapTimeout))
	if err != nil {
		t.Fatal(err)
	}
	if id != 3 {
		t.Fatalf("awaitDevice = %d, want 3", id)
	}
	if waited := time.Since(start); waited < k.nodeGrace {
		t.Fatalf("awaitDevice made the node after %v, before the grace of %v", waited, k.nodeGrace)
	}
	want := []mknodCall{{filepath.Join(k.dev, "rbd3"), unix.S_IFBLK | 0o600, unix.Mkdev(251, 48)}}
	if got := k.mknods(); len(got) != 1 || got[0] != want[0] {
		t.Fatalf("mknod calls %+v, want %+v", got, want)
	}
}

// A node the kernel makes within the grace (devtmpfs, udev) is used as it
// is.
func TestMapUsesTheKernelsDeviceNode(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	k.nodeGrace = 5 * time.Second
	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = os.WriteFile(filepath.Join(k.dev, "rbd3"), nil, 0o600)
	}()
	if id, err := k.awaitDevice(t.Context(), devNodeSpec(), time.Now().Add(k.mapTimeout)); err != nil || id != 3 {
		t.Fatalf("awaitDevice = %d, %v; want 3", id, err)
	}
	if got := k.mknods(); len(got) != 0 {
		t.Fatalf("mknod calls %+v, want none", got)
	}
}

// Unmap removes a node awaitDevice made, and leaves the kernel's alone.
func TestUnmapRemovesTheDeviceNodeItMade(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	if _, err := k.awaitDevice(t.Context(), devNodeSpec(), time.Now().Add(k.mapTimeout)); err != nil {
		t.Fatal(err)
	}
	if err := k.Unmap(3); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(k.dev, "rbd3")); !os.IsNotExist(err) {
		t.Fatalf("the node awaitDevice made is still there: %v", err)
	}

	kernels := newDevNodeKernel(t, 4, devNodeSpec(), 251, 64)
	node := filepath.Join(kernels.dev, "rbd4")
	if err := os.WriteFile(node, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := kernels.awaitDevice(t.Context(), devNodeSpec(), time.Now().Add(kernels.mapTimeout)); err != nil {
		t.Fatal(err)
	}
	if err := kernels.Unmap(4); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(node); err != nil {
		t.Fatalf("Unmap removed the kernel's node: %v", err)
	}
}

// The node's default grace is a moment, well within a map's timeout.
func TestDefaultNodeGrace(t *testing.T) {
	n, err := New(Options{StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	k := n.k.(*sysfsKernel)
	if k.nodeGrace <= 0 || k.nodeGrace > 5*time.Second || k.mknod == nil {
		t.Fatalf("the sysfs kernel's node grace %v, mknod set %v", k.nodeGrace, k.mknod != nil)
	}
}

// The kernel (or udev) makes the node between the lookup and mknod:
// mknod's EEXIST is the node being there. awaitDevice uses it, and
// Unmap leaves it, since it is not the provider's.
func TestMapUsesANodeMadeDuringMknod(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	k.mknod = func(path string, _ uint32, _ uint64) error {
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			return err
		}
		return &os.PathError{Op: "mknod", Path: path, Err: unix.EEXIST}
	}
	id, err := k.awaitDevice(t.Context(), devNodeSpec(), time.Now().Add(k.mapTimeout))
	if err != nil || id != 3 {
		t.Fatalf("awaitDevice with a node made during mknod = %d, %v; want 3", id, err)
	}
	if err := k.Unmap(3); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(k.dev, "rbd3")); err != nil {
		t.Fatalf("Unmap removed a node it did not make: %v", err)
	}
}

// A node that is gone again between mknod's EEXIST and the stat after it
// is not there yet: awaitDevice looks again and makes it.
func TestMapRetriesANodeGoneAfterEEXIST(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	made := k.mknod
	calls := 0
	k.mknod = func(path string, mode uint32, dev uint64) error {
		calls++
		if calls == 1 {
			return &os.PathError{Op: "mknod", Path: path, Err: unix.EEXIST}
		}
		return made(path, mode, dev)
	}
	id, err := k.awaitDevice(t.Context(), devNodeSpec(), time.Now().Add(k.mapTimeout))
	if err != nil || id != 3 {
		t.Fatalf("awaitDevice with a node gone after EEXIST = %d, %v; want 3", id, err)
	}
	if calls != 2 {
		t.Fatalf("mknod called %d times, want 2", calls)
	}
	if err := k.Unmap(3); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(k.dev, "rbd3")); !os.IsNotExist(err) {
		t.Fatalf("the node awaitDevice made is still there: %v", err)
	}
}
