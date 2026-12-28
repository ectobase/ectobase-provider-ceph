// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"encoding/base64"
	"errors"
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
	k.sysfsKernel = &sysfsKernel{bus: bus, dev: dev, mapTimeout: 5 * time.Second, log: slog.Default(),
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
	return mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "[v2:192.0.2.1:3300]", Address: fakeAddress,
		Key: base64.StdEncoding.EncodeToString([]byte("secret"))}, User: "ecto-a"}
}

// A /dev that is no devtmpfs (a container's tmpfs, as in a kind node)
// never gets /dev/rbd<N>: awaitDevice (Map, once the mapping is added) makes
// the node from sysfs's major:minor, a block device of mode 0600 (share sets
// the group's). At its first look, its deadline over: a guest in migration
// waits for it.
func TestMapMakesAMissingDeviceNode(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	id, err := k.awaitDevice(t.Context(), devNodeSpec(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if id != 3 {
		t.Fatalf("awaitDevice = %d, want 3", id)
	}
	want := []mknodCall{{filepath.Join(k.dev, "rbd3"), unix.S_IFBLK | 0o600, unix.Mkdev(251, 48)}}
	if got := k.mknods(); len(got) != 1 || got[0] != want[0] {
		t.Fatalf("mknod calls %+v, want %+v", got, want)
	}
}

// The node the kernel made (devtmpfs) is used as it is.
func TestMapUsesTheKernelsDeviceNode(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	if err := os.WriteFile(filepath.Join(k.dev, "rbd3"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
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
	if err := k.Unmap(3, func() {}); err != nil {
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
	if err := kernels.Unmap(4, func() {}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(node); err != nil {
		t.Fatalf("Unmap removed the kernel's node: %v", err)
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
	if err := k.Unmap(3, func() {}); err != nil {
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
	if err := k.Unmap(3, func() {}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(k.dev, "rbd3")); !os.IsNotExist(err) {
		t.Fatalf("the node awaitDevice made is still there: %v", err)
	}
}

// TestProbeAnswer: only the kernel's ESHUTDOWN, Ceph's EBLOCKLISTED, says that the
// client is cut off. Taken for that wrongly, a device would go whose writes could
// still be flushed.
func TestProbeAnswer(t *testing.T) {
	for _, c := range []struct {
		name    string
		refresh error
		refused bool
	}{
		{"blocklisted", unix.ESHUTDOWN, true},
		{"the user's caps do not cover it", unix.EPERM, false},
		{"another error", unix.EIO, false},
		{"it times out", unix.ETIMEDOUT, false},
	} {
		err := probeAnswer(&os.PathError{Op: "write", Path: "refresh", Err: c.refresh})
		if err == nil || errors.Is(err, errRefused) != c.refused {
			t.Errorf("%s: %v, want refused %v", c.name, err, c.refused)
		}
	}
	if err := probeAnswer(nil); err != nil {
		t.Errorf("answered: %v", err)
	}
}

// TestProbeOfABadBlock: Ceph answers the client, and a read fails all the same.
func TestProbeOfABadBlock(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	refresh := filepath.Join(k.bus, "devices", "3", "refresh")
	if err := os.WriteFile(refresh, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := k.Probe(3); err == nil || errors.Is(err, errRefused) {
		t.Fatalf("a device that cannot be read: %v, want an error that ends nothing", err)
	}
	if b, err := os.ReadFile(refresh); err != nil || string(b) != "1" {
		t.Fatalf("the header was not asked for: %q, %v", b, err)
	}
}

// TestAnUnmapThatWaitsHoldsNobodyUp: the kernel gives the image's lock back before
// a mapping goes, and waits for Ceph with it. The node it made is gone by then, and
// is there again if the kernel refuses.
func TestAnUnmapThatWaitsHoldsNobodyUp(t *testing.T) {
	k := newDevNodeKernel(t, 3, devNodeSpec(), 251, 48)
	if _, err := k.awaitDevice(t.Context(), devNodeSpec(), time.Now().Add(k.mapTimeout)); err != nil {
		t.Fatal(err)
	}
	remove, node := filepath.Join(k.bus, "remove_single_major"), filepath.Join(k.dev, "rbd3")
	if err := errors.Join(os.Remove(remove), unix.Mkfifo(remove, 0o600)); err != nil {
		t.Fatal(err)
	}
	gone := make(chan error, 1)
	go func() { gone <- k.Unmap(3, func() {}) }() // Waits for a reader.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		if _, err := os.Stat(node); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the node stays while the mapping goes")
		}
	}
	other := make(chan error, 1)
	go func() { _, _, err := k.findDevice(mapSpec{}); other <- err }()
	select {
	case err := <-other:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("another volume's lookup waits for the unmap")
	}
	if _, err := os.ReadFile(remove); err != nil {
		t.Fatal(err)
	}
	if err := <-gone; err != nil {
		t.Fatal(err)
	}

	if _, err := k.awaitDevice(t.Context(), devNodeSpec(), time.Now().Add(k.mapTimeout)); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(os.Remove(remove), os.Mkdir(remove, 0o700)); err != nil { // Refuses the write.
		t.Fatal(err)
	}
	if err := k.Unmap(3, func() {}); err == nil {
		t.Fatal("Unmap passed the kernel's refusal")
	}
	if _, err := os.Stat(node); err != nil || !k.made[3] {
		t.Fatalf("the node of a mapping that stays: %v, made %v", err, k.made)
	}
}
