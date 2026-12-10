// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestStagingsLiveApartFromTheNodeState: an attachment id may be any valid
// id, also one of the node's own file names.
func TestStagingsLiveApartFromTheNodeState(t *testing.T) {
	n, opts := newFakeNode(t)
	atts := []string{stateFile, stateFile + ".tmp"}
	for _, att := range atts {
		if _, err := n.Stage(t.Context(), fakeReq(att, "vol-"+att, 1)); err != nil {
			t.Fatalf("Stage of attachment %s: %v", att, err)
		}
	}
	if fi, err := os.Stat(filepath.Join(opts.StateDir, stateFile)); err != nil || !fi.Mode().IsRegular() {
		t.Fatalf("the node state %s: %v, want a regular file", stateFile, err)
	}
	restarted := mustNew(t, opts)
	for _, att := range atts {
		if restarted.daemonPID(att) == 0 {
			t.Fatalf("the restarted node did not adopt the daemon of %s", att)
		}
		if _, err := restarted.Unstage(t.Context(), unstageReq(att, "vol-"+att, 1)); err != nil {
			t.Fatal(err)
		}
	}
	waitServing(t, opts.StateDir, 0)
}

// TestSocketPathLimit: a socket path of exactly 107 bytes is staged, one of
// 108 is InvalidArgument (Decision 6).
func TestSocketPathLimit(t *testing.T) {
	base := fakeOptions(t)
	const att = "att-boundary"
	tail := len("/"+stagingsDir+"/"+att+"/") + len(socketFile)
	pad := maxSocketPath - len(base.StateDir) - 1 - tail
	for _, extra := range []int{0, 1} {
		opts := base
		opts.StateDir = filepath.Join(base.StateDir, strings.Repeat("d", pad+extra))
		n := mustNew(t, opts)
		sock := n.socket(att)
		if len(sock) != maxSocketPath+extra {
			t.Fatalf("the socket path %s is %d bytes, want %d", sock, len(sock), maxSocketPath+extra)
		}
		_, err := n.Stage(t.Context(), fakeReq(att, "vol-1", 1))
		if extra == 0 && err != nil {
			t.Fatalf("Stage with a socket path of %d bytes: %v", len(sock), err)
		}
		if extra == 1 && status.Code(err) != codes.InvalidArgument {
			t.Fatalf("Stage with a socket path of %d bytes = %v, want InvalidArgument", len(sock), err)
		}
		if _, err := n.Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
			t.Fatal(err)
		}
	}
	waitServing(t, base.StateDir, 0)
}

// TestAnotherSpellingOfTheStateDirAdopts: the state directory is
// canonicalized, so a node started with a symlink to it, or with a
// redundant path, re-adopts the daemons the command lines name by the
// canonical path.
func TestAnotherSpellingOfTheStateDirAdopts(t *testing.T) {
	n, opts := newFakeNode(t)
	const att = "att-1"
	if _, err := n.Stage(t.Context(), fakeReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	pid := n.daemonPID(att)
	link := filepath.Join(shortDir(t), "l")
	if err := os.Symlink(opts.StateDir, link); err != nil {
		t.Fatal(err)
	}
	for _, spelling := range []string{link, opts.StateDir + "/./"} {
		o := opts
		o.StateDir = spelling
		if got := mustNew(t, o).daemonPID(att); got != pid {
			t.Fatalf("a node on %s adopted pid %d, want %d", spelling, got, pid)
		}
	}
	if _, err := n.Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
}
