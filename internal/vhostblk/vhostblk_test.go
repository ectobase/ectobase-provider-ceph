// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package vhostblk_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
	"github.com/ectobase/ectobase-provider-ceph/internal/vhostblk"
)

// serveFile exports a raw file over vhost-user-blk with qemu-storage-daemon,
// read-only unless writable, and returns the socket and the file.
func serveFile(t *testing.T, data []byte, writable bool) (sock, img string) {
	t.Helper()
	bin, err := exec.LookPath("qemu-storage-daemon")
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("/tmp", "vhostblk-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	img, sock = filepath.Join(dir, "disk.raw"), filepath.Join(dir, "vhost.sock")
	ro, w := "on", "off"
	if writable {
		ro, w = "off", "on"
	}
	if err := os.WriteFile(img, data, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin,
		"--blockdev", "driver=file,node-name=disk,filename="+img+",read-only="+ro,
		"--export", "type=vhost-user-blk,id=e,node-name=disk,addr.type=unix,addr.path="+sock+",writable="+w)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(sock); err == nil {
			return sock, img
		}
		if time.Now().After(deadline) {
			t.Fatalf("qemu-storage-daemon did not create %s: %s", sock, log.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestReadThroughQemuStorageDaemon(t *testing.T) {
	data := ocitest.Pattern(3<<20+4096, 7)
	sock, _ := serveFile(t, data, false)

	c, err := vhostblk.Dial(sock, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 0, len(data))
	for off := 0; off < len(data); {
		n := min(1<<20, len(data)-off)
		buf := make([]byte, n)
		if _, err := c.ReadAt(buf, int64(off)); err != nil {
			t.Fatalf("ReadAt(%d bytes at %d): %v", n, off, err)
		}
		got = append(got, buf...)
		off += n
	}
	if !bytes.Equal(got, data) {
		t.Fatal("read other bytes than the file holds")
	}
	if _, err := c.ReadAt(make([]byte, 100), 0); err == nil {
		t.Fatal("an unaligned read succeeded")
	}
	if _, err := c.ReadAt(make([]byte, vhostblk.MaxRead+512), 0); err == nil {
		t.Fatal("a read larger than MaxRead succeeded")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	// The backend serves a second frontend after the first left.
	c, err = vhostblk.Dial(sock, 10*time.Second)
	if err != nil {
		t.Fatalf("reconnecting: %v", err)
	}
	defer func() { _ = c.Close() }()
	sector := make([]byte, 4096)
	if _, err := c.ReadAt(sector, 1<<20); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(sector, data[1<<20:1<<20+4096]) {
		t.Fatal("the second frontend read other bytes")
	}
}

func TestWriteThroughQemuStorageDaemon(t *testing.T) {
	data := ocitest.Pattern(2<<20, 8)
	sock, img := serveFile(t, data, true)
	c, err := vhostblk.Dial(sock, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	block := ocitest.Pattern(64<<10, 9)
	if _, err := c.WriteAt(block, 1<<20); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(block))
	if _, err := c.ReadAt(got, 1<<20); err != nil || !bytes.Equal(got, block) {
		t.Fatalf("read back %v, want the written block", err)
	}
	file, err := os.ReadFile(img)
	if err != nil {
		t.Fatal(err)
	}
	want := append(append(append([]byte{}, data[:1<<20]...), block...), data[1<<20+len(block):]...)
	if !bytes.Equal(file, want) {
		t.Fatal("the file does not hold the write")
	}
	if _, err := c.WriteAt(make([]byte, 100), 0); err == nil {
		t.Fatal("an unaligned write succeeded")
	}
}
