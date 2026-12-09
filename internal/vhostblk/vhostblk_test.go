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

// serveFile exports a raw file read-only over vhost-user-blk with
// qemu-storage-daemon and returns the socket.
func serveFile(t *testing.T, data []byte) string {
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
	img, sock := filepath.Join(dir, "disk.raw"), filepath.Join(dir, "vhost.sock")
	if err := os.WriteFile(img, data, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin,
		"--blockdev", "driver=file,node-name=disk,filename="+img+",read-only=on",
		"--export", "type=vhost-user-blk,id=e,node-name=disk,addr.type=unix,addr.path="+sock+",writable=off")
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
			return sock
		}
		if time.Now().After(deadline) {
			t.Fatalf("qemu-storage-daemon did not create %s: %s", sock, log.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestReadThroughQemuStorageDaemon(t *testing.T) {
	data := ocitest.Pattern(3<<20+4096, 7)
	sock := serveFile(t, data)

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
