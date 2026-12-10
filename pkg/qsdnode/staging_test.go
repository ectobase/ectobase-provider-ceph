// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"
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

// TestRetriedStageAfterALostStateRunsOneDaemon: an agent that lost its
// state after starting a daemon (a crash before it wrote node.json) leaves
// the daemon running; the retried Stage replaces it instead of starting a
// second one on the same socket.
func TestRetriedStageAfterALostStateRunsOneDaemon(t *testing.T) {
	n, opts := newFakeNode(t)
	const att = "att-1"
	req := fakeReq(att, "vol-1", 1)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(opts.StateDir, stateFile)); err != nil {
		t.Fatal(err)
	}
	restarted := mustNew(t, opts)
	if _, err := restarted.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	waitServing(t, opts.StateDir, 1)
	if pids := serving(opts.StateDir); pids[0] != restarted.daemonPID(att) {
		t.Fatalf("pid %d serves the socket, want the node's daemon %d", pids[0], restarted.daemonPID(att))
	}
	if _, err := restarted.Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	waitServing(t, opts.StateDir, 0)
}

// TestUnstageWithoutAStagingCleansUp: an Unstage the node has no staging
// for still stops a daemon serving the attachment's socket and removes its
// keyring, with or without a pidfile.
func TestUnstageWithoutAStagingCleansUp(t *testing.T) {
	for _, pidfile := range []bool{true, false} {
		n, opts := newFakeNode(t)
		const att = "att-1"
		if _, err := n.Stage(t.Context(), fakeReq(att, "vol-1", 1)); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(opts.StateDir, stateFile)); err != nil {
			t.Fatal(err)
		}
		if !pidfile {
			if err := os.Remove(filepath.Join(n.dir(att), pidFile)); err != nil {
				t.Fatal(err)
			}
		}
		restarted := mustNew(t, opts)
		if _, err := restarted.Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
			t.Fatal(err)
		}
		waitServing(t, opts.StateDir, 0)
		if _, err := os.Stat(filepath.Join(n.dir(att), keyringFile)); !os.IsNotExist(err) {
			t.Fatalf("Unstage (pidfile %v) left the keyring: %v", pidfile, err)
		}
	}
}

// TestStageIsPendingWhileTheDaemonStarts: the staging is on disk, pending,
// before its daemon starts, so a crash during the start leaves a staging an
// Unstage removes; it is no longer pending once the daemon serves.
func TestStageIsPendingWhileTheDaemonStarts(t *testing.T) {
	opts := fakeOptions(t)
	slow := filepath.Join(shortDir(t), "qemu-storage-daemon")
	if err := os.WriteFile(slow, []byte("#!/bin/sh\nsleep 1\nexec "+opts.QemuStorageDaemon+" \"$@\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	opts.QemuStorageDaemon = slow
	n := mustNew(t, opts)
	const att = "att-1"
	done := make(chan error, 1)
	go func() { _, err := n.Stage(context.Background(), fakeReq(att, "vol-1", 1)); done <- err }()
	pendingSeen := false
	for !pendingSeen {
		select {
		case err := <-done:
			t.Fatalf("Stage returned (%v) before its staging was on disk as pending", err)
		case <-time.After(10 * time.Millisecond):
		}
		st, err := loadState(opts.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		s, ok := st.Stagings[att]
		pendingSeen = ok && s.Pending
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	st, err := loadState(opts.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := st.Stagings[att]; !ok || s.Pending {
		t.Fatalf("the served staging is %+v (%v), want it not pending", s, ok)
	}
	if _, err := n.Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
}

// TestAPendingStagingAfterACrash: a staging a crash left pending, with its
// daemon running, is restarted by the retried Stage, one daemon, and
// removed by an Unstage.
func TestAPendingStagingAfterACrash(t *testing.T) {
	n, opts := newFakeNode(t)
	const att = "att-1"
	req := fakeReq(att, "vol-1", 1)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	first := n.daemonPID(att)
	// The crash came after the daemon served, before the staging was
	// marked served.
	st, err := loadState(opts.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	s := st.Stagings[att]
	s.Pending = true
	st.Stagings[att] = s
	if err := saveState(opts.StateDir, st); err != nil {
		t.Fatal(err)
	}

	restarted := mustNew(t, opts)
	if _, err := restarted.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	waitServing(t, opts.StateDir, 1)
	if p := restarted.daemonPID(att); p == 0 || p == first {
		t.Fatalf("the pending staging's daemon was not restarted (pid %d, was %d)", p, first)
	}
	if st, err = loadState(opts.StateDir); err != nil || st.Stagings[att].Pending {
		t.Fatalf("the restarted staging is still pending (%v)", err)
	}
	// Once more pending, then a restart and an Unstage.
	s = st.Stagings[att]
	s.Pending = true
	st.Stagings[att] = s
	if err := saveState(opts.StateDir, st); err != nil {
		t.Fatal(err)
	}
	if _, err := mustNew(t, opts).Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	waitServing(t, opts.StateDir, 0)
	if _, err := os.Stat(n.dir(att)); !os.IsNotExist(err) {
		t.Fatalf("Unstage of a pending staging left its directory: %v", err)
	}
}

// TestTheNodeStateHoldsNoKey: the credential lives only in the staging's
// keyring (ERI spec §7); node.json keeps a digest of it, so a restarted
// node still tells a repeated Stage (nothing to do) from one with another
// key (re-issued by the backend: the daemon restarts with it).
func TestTheNodeStateHoldsNoKey(t *testing.T) {
	n, opts := newFakeNode(t)
	const att = "att-1"
	req := fakeReq(att, "vol-1", 1)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(opts.StateDir, stateFile))
	if err != nil {
		t.Fatal(err)
	}
	for _, enc := range []string{fakeKey, base64.StdEncoding.EncodeToString([]byte(fakeKey))} {
		if strings.Contains(string(raw), enc) {
			t.Fatalf("%s holds the key: %s", stateFile, raw)
		}
	}
	st, err := loadState(opts.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	stored := &volumenodev1alpha1.StageRequest{}
	if err := proto.Unmarshal(st.Stagings[att].Request, stored); err != nil {
		t.Fatal(err)
	}
	if len(stored.GetConnection().GetCredential()) != 0 {
		t.Fatal("the stored request holds the credential")
	}
	if stored.GetConnection().GetHandle() != req.GetConnection().GetHandle() {
		t.Fatalf("the stored request lost its connection: %v", stored)
	}

	for i := range 2 {
		node := n
		if i == 1 {
			node = mustNew(t, opts)
		}
		pid := node.daemonPID(att)
		if _, err := node.Stage(t.Context(), req); err != nil || node.daemonPID(att) != pid {
			t.Fatalf("a repeated Stage: %v (pid %d, was %d)", err, node.daemonPID(att), pid)
		}
		other := proto.CloneOf(req)
		other.Connection.Credential = fmt.Appendf(nil, "AQBanotherkeyanotherkeyanotherkey%d==", i)
		if _, err := node.Stage(t.Context(), other); err != nil || node.daemonPID(att) == pid {
			t.Fatalf("a repeated Stage with another key = %v (pid %d, was %d), want a restart", err, node.daemonPID(att), pid)
		}
		req = other
	}
	if raw, err := os.ReadFile(filepath.Join(opts.StateDir, stateFile)); err != nil || strings.Contains(string(raw), "anotherkey") {
		t.Fatalf("%s holds the re-issued key (%v)", stateFile, err)
	}
	if _, err := mustNew(t, opts).Stage(t.Context(), req); err != nil {
		t.Fatalf("a repeated Stage with the re-issued key after a restart: %v", err)
	}
	if _, err := n.Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
}

// TestAReleasedAttachmentStaysWithItsVolume: an unstaged attachment id
// staged again for another volume is CONFLICT, as for its own volume (the
// tracker's tombstone), before and after a restart.
func TestAReleasedAttachmentStaysWithItsVolume(t *testing.T) {
	n, opts := newFakeNode(t)
	const att = "att-1"
	if _, err := n.Stage(t.Context(), fakeReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*Node{n, mustNew(t, opts)} {
		if _, err := node.Stage(t.Context(), fakeReq(att, "vol-2", 1)); eristatus.Reason(err) != eristatus.ReasonConflict {
			t.Fatalf("Stage of released attachment %s for another volume = %v, want CONFLICT", att, err)
		}
	}
	waitServing(t, opts.StateDir, 0)
}

// TestASlowStartBlocksNoOtherAttachment: a daemon slow to serve holds up
// its own attachment only; others are staged, unstaged and promoted
// meanwhile.
func TestASlowStartBlocksNoOtherAttachment(t *testing.T) {
	opts := fakeOptions(t)
	slow := filepath.Join(shortDir(t), "qemu-storage-daemon")
	body := "#!/bin/sh\ncase \"$*\" in *att-slow*) sleep 3 ;; esac\nexec " + opts.QemuStorageDaemon + " \"$@\"\n"
	if err := os.WriteFile(slow, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	opts.QemuStorageDaemon = slow
	n := mustNew(t, opts)
	done := make(chan error, 1)
	go func() { _, err := n.Stage(context.Background(), fakeReq("att-slow", "vol-slow", 1)); done <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for n.pending("att-slow") == false {
		if time.Now().After(deadline) {
			t.Fatal("the slow Stage did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	start := time.Now()
	for i, vol := range []string{"vol-1", "vol-2"} {
		att := fmt.Sprintf("att-%d", i)
		if _, err := n.Stage(t.Context(), fakeReq(att, vol, 1)); err != nil {
			t.Fatal(err)
		}
		if _, err := n.Promote(t.Context(), &volumenodev1alpha1.PromoteRequest{AttachmentId: att, VolumeId: vol, Epoch: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := n.Unstage(t.Context(), unstageReq(att, vol, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("other attachments took %v: the slow start held them up", took)
	}
	if !n.pending("att-slow") {
		t.Fatal("the slow Stage was done before the others: the test proves nothing")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := n.Unstage(t.Context(), unstageReq("att-slow", "vol-slow", 1)); err != nil {
		t.Fatal(err)
	}
	waitServing(t, opts.StateDir, 0)
}

// TestConcurrentStagings: many attachments of a few volumes staged,
// promoted and unstaged at once (run with -race).
func TestConcurrentStagings(t *testing.T) {
	n, opts := newFakeNode(t)
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 8 {
		wg.Go(func() {
			att, vol := fmt.Sprintf("att-%d", i), fmt.Sprintf("vol-%d", i%3)
			epoch := int64(i + 1)
			if _, err := n.Stage(context.Background(), fakeReq(att, vol, epoch)); err != nil {
				// Attachments of one volume supersede each other: a
				// lower epoch arriving later is STALE_EPOCH.
				if eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
					errs <- fmt.Errorf("Stage %s: %w", att, err)
				}
				return
			}
			_, _ = n.Promote(context.Background(), &volumenodev1alpha1.PromoteRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch})
			if _, err := n.Unstage(context.Background(), unstageReq(att, vol, epoch)); err != nil {
				errs <- fmt.Errorf("Unstage %s: %w", att, err)
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	waitServing(t, opts.StateDir, 0)
	if _, err := mustNew(t, opts).Stage(t.Context(), fakeReq("att-0", "vol-0", 1)); err == nil {
		t.Fatal("a released attachment was staged again after a restart")
	}
}

// testGroup is a group of this user's to give the sockets to: a
// supplementary one if there is any, so a chgrp is visible.
func testGroup(t *testing.T) int {
	t.Helper()
	groups, err := os.Getgroups()
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range groups {
		if g != os.Getgid() {
			return g
		}
	}
	return os.Getgid()
}

func assertMode(t *testing.T, path string, perm os.FileMode, gid int) {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != perm {
		t.Errorf("%s has mode %v, want %v", path, fi.Mode().Perm(), perm)
	}
	if got := int(fi.Sys().(*syscall.Stat_t).Gid); gid >= 0 && got != gid {
		t.Errorf("%s has group %d, want %d", path, got, gid)
	}
}

// TestSocketGroup: with a socket group, a hypervisor in that group (not
// the agent's uid) can reach and open the sockets, and nothing else: the
// directories are 0710 and the socket 0660, all of that group; the keyring
// stays 0600. Without one, the state directory is 0700 whatever it was.
func TestSocketGroup(t *testing.T) {
	opts := fakeOptions(t)
	if err := os.Chmod(opts.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mustNew(t, opts)
	assertMode(t, opts.StateDir, 0o700, -1)

	gid := testGroup(t)
	opts.SocketGroup = strconv.Itoa(gid)
	n := mustNew(t, opts)
	const att = "att-1"
	if _, err := n.Stage(t.Context(), fakeReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	assertMode(t, opts.StateDir, 0o710, gid)
	assertMode(t, filepath.Join(opts.StateDir, stagingsDir), 0o710, gid)
	assertMode(t, n.dir(att), 0o710, gid)
	assertMode(t, n.socket(att), 0o660, gid)
	assertMode(t, filepath.Join(n.dir(att), keyringFile), 0o600, -1)
	assertMode(t, filepath.Join(opts.StateDir, stateFile), 0o600, -1)
	if _, err := n.Unstage(t.Context(), unstageReq(att, "vol-1", 1)); err != nil {
		t.Fatal(err)
	}

	opts.SocketGroup = "no-such-group-qsdnode"
	if _, err := New(opts); err == nil {
		t.Fatal("New accepted an unknown socket group")
	}
}

// TestAFailedStageIsUndone: a Stage whose daemon fails leaves no grant, no
// staging and no directory, so another attachment takes the volume at the
// same epoch.
func TestAFailedStageIsUndone(t *testing.T) {
	opts := fakeOptions(t)
	failing := filepath.Join(shortDir(t), "qemu-storage-daemon")
	body := "#!/bin/sh\ncase \"$*\" in *att-fail*) echo cannot open the image >&2; exit 1 ;; esac\nexec " + opts.QemuStorageDaemon + " \"$@\"\n"
	if err := os.WriteFile(failing, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	opts.QemuStorageDaemon = failing
	n := mustNew(t, opts)
	if _, err := n.Stage(t.Context(), fakeReq("att-fail", "vol-1", 1)); status.Code(err) != codes.Unavailable {
		t.Fatalf("a Stage whose daemon fails = %v, want Unavailable", err)
	}
	if s, known := n.tracker.Snapshot("vol-1"); known {
		t.Fatalf("the failed Stage left the volume's tracker state %+v", s)
	}
	if _, err := os.Stat(n.dir("att-fail")); !os.IsNotExist(err) {
		t.Fatalf("the failed Stage left its directory: %v", err)
	}
	if st, err := loadState(opts.StateDir); err != nil || len(st.Stagings) != 0 || len(st.Subjects) != 0 {
		t.Fatalf("the node state after a failed Stage: %+v, %v", st, err)
	}
	if _, err := n.Stage(t.Context(), fakeReq("att-ok", "vol-1", 1)); err != nil {
		t.Fatalf("another attachment at the same epoch after a failed Stage: %v", err)
	}
	if _, err := n.Unstage(t.Context(), unstageReq("att-ok", "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
}

// TestUnstageSurvivesARestart: what Unstage recorded (the staging gone, the
// attachment tombstoned, the volume's epoch) is on disk.
func TestUnstageSurvivesARestart(t *testing.T) {
	n, opts := newFakeNode(t)
	if _, err := n.Stage(t.Context(), fakeReq("att-a", "vol-1", 2)); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Unstage(t.Context(), unstageReq("att-a", "vol-1", 2)); err != nil {
		t.Fatal(err)
	}
	restarted := mustNew(t, opts)
	if _, err := restarted.Stage(t.Context(), fakeReq("att-a", "vol-1", 2)); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Stage of the unstaged attachment after a restart = %v, want CONFLICT", err)
	}
	if _, err := restarted.Stage(t.Context(), fakeReq("att-b", "vol-1", 1)); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("Stage below the volume's epoch after a restart = %v, want STALE_EPOCH", err)
	}
	waitServing(t, opts.StateDir, 0)
}

// TestPromoteAfterUnstageAndRestart: a repeated Promote of an unstaged
// attachment answers as before, after a restart too.
func TestPromoteAfterUnstageAndRestart(t *testing.T) {
	n, opts := newFakeNode(t)
	promote := &volumenodev1alpha1.PromoteRequest{AttachmentId: "att-a", VolumeId: "vol-1", Epoch: 1}
	if _, err := n.Stage(t.Context(), fakeReq("att-a", "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Promote(t.Context(), promote); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Unstage(t.Context(), unstageReq("att-a", "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := mustNew(t, opts).Promote(t.Context(), promote); err != nil {
		t.Fatalf("a repeated Promote after Unstage and a restart: %v", err)
	}
}

// TestPromoteChecksVolumeAndEpoch: a Promote must name the volume and the
// epoch the attachment stages.
func TestPromoteChecksVolumeAndEpoch(t *testing.T) {
	n, _ := newFakeNode(t)
	if _, err := n.Stage(t.Context(), fakeReq("att-a", "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
	for _, p := range []*volumenodev1alpha1.PromoteRequest{
		{AttachmentId: "att-a", VolumeId: "vol-1", Epoch: 2},
		{AttachmentId: "att-a", VolumeId: "vol-2", Epoch: 1},
	} {
		if _, err := n.Promote(t.Context(), p); eristatus.Reason(err) != eristatus.ReasonConflict {
			t.Fatalf("Promote(%v) = %v, want CONFLICT", p, err)
		}
	}
	if _, err := n.Unstage(t.Context(), unstageReq("att-a", "vol-1", 1)); err != nil {
		t.Fatal(err)
	}
}
