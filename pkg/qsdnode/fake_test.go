// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// fakeKey is the credential of fakeReq's connections.
const fakeKey = "AQBfakefakefakefakefakefakefakefakefake=="

// fakeDaemon writes a stand-in qemu-storage-daemon that needs no cluster:
// it serves the staging's socket by exec'ing the real daemon on a raw
// image. It is named qemu-storage-daemon, so the process it becomes passes
// adoption's executable check.
func fakeDaemon(t testing.TB) string {
	t.Helper()
	real, err := exec.LookPath("qemu-storage-daemon")
	if err != nil {
		t.Fatal(err)
	}
	dir := shortDir(t)
	img := filepath.Join(dir, "disk.raw")
	if err := os.WriteFile(img, make([]byte, 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "qemu-storage-daemon")
	body := `#!/bin/sh
for a in "$@"; do
	case "$a" in *addr.path=*) sock=$(printf '%s' "$a" | sed 's/.*addr.path=\([^,]*\).*/\1/') ;; esac
done
exec ` + real + ` --blockdev driver=file,node-name=disk,filename=` + img + `,read-only=on \
	--export type=vhost-user-blk,id=e,node-name=disk,addr.type=unix,addr.path="$sock",writable=off
`
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return script
}

// fakeOptions are the options of a node in a fresh state directory whose
// daemons are fakeDaemon's. Every daemon serving a socket under the state
// directory is killed when the test ends.
func fakeOptions(t testing.TB) Options {
	t.Helper()
	bin := fakeDaemon(t)
	dir := shortDir(t)
	killUnder(t, dir)
	return Options{StateDir: dir, QemuStorageDaemon: bin, Log: slog.New(slog.DiscardHandler)}
}

func newFakeNode(t testing.TB) (*Node, Options) {
	t.Helper()
	opts := fakeOptions(t)
	n, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return n, opts
}

func mustNew(t testing.TB, opts Options) *Node {
	t.Helper()
	n, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// fakeReq is a Stage request with a connection no cluster backs; a
// fakeDaemon serves it.
func fakeReq(att, vol string, epoch int64) *volumenodev1alpha1.StageRequest {
	c := rbdconn.Connection{Pool: "rbd", Namespace: vol, Image: "disk", MonHost: "[v2:127.0.0.1:1]", FSID: "fsid", Key: fakeKey}
	return &volumenodev1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch, Mode: active, Connection: c.Proto()}
}

func unstageReq(att, vol string, epoch int64) *volumenodev1alpha1.UnstageRequest {
	return &volumenodev1alpha1.UnstageRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch}
}

// serving returns the pids of the live processes whose command line names
// a socket path under prefix.
func serving(prefix string) []int {
	var pids []int
	entries, _ := os.ReadDir("/proc")
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil || !bytes.Contains(b, []byte("addr.path="+prefix)) {
			continue
		}
		if st, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)); err == nil && bytes.Contains(st, []byte(") Z ")) {
			continue
		}
		pids = append(pids, pid)
	}
	return pids
}

// waitServing waits until exactly want processes serve sockets under
// prefix, and fails the test otherwise.
func waitServing(t testing.TB, prefix string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := serving(prefix)
		if len(got) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d processes serve sockets under %s (pids %v), want %d", len(got), prefix, got, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// killUnder SIGKILLs, when the test ends, every process serving a socket
// under dir, so no failed test leaves a daemon behind.
func killUnder(t testing.TB, dir string) {
	t.Cleanup(func() {
		for _, pid := range serving(dir) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
}
