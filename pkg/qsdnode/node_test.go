// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
	"github.com/ectobase/ectobase-provider-ceph/internal/vhostblk"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// readSocket reads n bytes from the start of the disk behind a
// vhost-user-blk socket.
func readSocket(t testing.TB, sock string, n int) []byte {
	t.Helper()
	c, err := vhostblk.Dial(sock, 30*time.Second)
	if err != nil {
		t.Fatalf("connecting to %s: %v", sock, err)
	}
	defer func() { _ = c.Close() }()
	out := make([]byte, 0, n)
	for off := 0; off < n; {
		chunk := make([]byte, min(1<<20, n-off))
		if _, err := c.ReadAt(chunk, int64(off)); err != nil {
			t.Fatalf("reading at %d: %v", off, err)
		}
		out = append(out, chunk...)
		off += len(chunk)
	}
	return out
}

func TestStageServesTheVolume(t *testing.T) {
	data := ocitest.Pattern(2<<20, 51)
	vol, att := newVolume(t, data), newID("att")
	dir := shortDir(t)
	n := newNodeIn(t, dir)
	req := stageReq(t, vol, att, 1, active)
	unstageLater(t, n, req)

	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, stagingsDir, att, socketFile)
	if got := resp.GetDevice().GetVhostUserBlkSocket(); got != sock {
		t.Fatalf("device socket %q, want %q", got, sock)
	}
	if resp.GetDecrypted() {
		t.Fatal("Stage without encryption reported decrypted")
	}
	for _, f := range []string{keyringFile, confFile} {
		if fi, err := os.Stat(filepath.Join(dir, stagingsDir, att, f)); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v, want mode 0600", f, err)
		}
	}
	if got := readSocket(t, sock, len(data)); !bytes.Equal(got, data) {
		t.Fatal("read other bytes through vhost-user-blk than the volume holds")
	}
	pid := n.daemonPID(att)
	again, err := n.Stage(t.Context(), req)
	if err != nil || !proto.Equal(again, resp) || n.daemonPID(att) != pid {
		t.Fatalf("repeated Stage = %v, %v (pid %d, was %d); want the first answer and the same daemon", again, err, n.daemonPID(att), pid)
	}

	unstage := &volumenodev1alpha1.UnstageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1}
	for range 2 {
		if _, err := n.Unstage(t.Context(), unstage); err != nil {
			t.Fatalf("Unstage (idempotent): %v", err)
		}
	}
	if processMatches(pid, sock, qsdExe) {
		t.Fatal("the daemon survived Unstage")
	}
	if _, err := os.Stat(filepath.Join(dir, stagingsDir, att)); !os.IsNotExist(err) {
		t.Fatalf("Unstage left the staging's directory: %v", err)
	}
	_, err = n.Stage(t.Context(), req)
	if r := eristatus.Reason(err); r != eristatus.ReasonConflict {
		t.Fatalf("Stage of an unstaged attachment = %v, want CONFLICT", err)
	}
}

func TestRestartReadoptsTheDaemon(t *testing.T) {
	data := ocitest.Pattern(1<<20, 52)
	vol, att := newVolume(t, data), newID("att")
	dir := shortDir(t)
	first := newNodeIn(t, dir)
	req := stageReq(t, vol, att, 1, active)
	resp, err := first.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	pid := first.daemonPID(att)

	// A restarted agent: a new Node on the same state directory.
	second := newNodeIn(t, dir)
	unstageLater(t, second, req)
	if second.daemonPID(att) != pid {
		t.Fatalf("the new node adopted pid %d, want %d", second.daemonPID(att), pid)
	}
	again, err := second.Stage(t.Context(), req)
	if err != nil || !proto.Equal(again, resp) || second.daemonPID(att) != pid {
		t.Fatalf("Stage after the restart = %v, %v (pid %d); want the same staging and daemon %d", again, err, second.daemonPID(att), pid)
	}

	// A dead daemon is restarted by the next Stage.
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for processMatches(pid, filepath.Join(dir, stagingsDir, att, socketFile), qsdExe) {
		if time.Now().After(deadline) {
			t.Fatal("the killed daemon is still running")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := second.Stage(t.Context(), req); err != nil {
		t.Fatalf("Stage with a dead daemon: %v", err)
	}
	if p := second.daemonPID(att); p == 0 || p == pid {
		t.Fatalf("the daemon was not restarted (pid %d)", p)
	}
	if got := readSocket(t, resp.GetDevice().GetVhostUserBlkSocket(), 4096); !bytes.Equal(got, data[:4096]) {
		t.Fatal("the restarted daemon serves other bytes")
	}
}

func TestStageRefusals(t *testing.T) {
	vol := newVolume(t, nil)
	n := newNodeIn(t, shortDir(t))

	ro := stageReq(t, vol, newID("att"), 1, active)
	ro.ReadOnly = true
	_, err := n.Stage(t.Context(), ro)
	if eristatus.Reason(err) != eristatus.ReasonUnsupported {
		t.Fatalf("a read-only Stage = %v, want UNSUPPORTED (Decision 8)", err)
	}
	enc := stageReq(t, vol, newID("att"), 1, active)
	enc.Encryption = &corev1alpha1.AtRestKey{KmsClass: "k", KeyId: "k"}
	if _, err := n.Stage(t.Context(), enc); eristatus.Reason(err) != eristatus.ReasonUnsupported {
		t.Fatalf("Stage with encryption = %v, want UNSUPPORTED", err)
	}
	bad := stageReq(t, vol, newID("att"), 1, active)
	bad.Connection.Driver = "nvme-of"
	_, err = n.Stage(t.Context(), bad)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Stage of another driver = %v, want InvalidArgument", err)
	}
	if strings.Contains(status.Convert(err).Message(), string(bad.GetConnection().GetCredential())) {
		t.Fatal("the error echoes the credential")
	}
	badID := stageReq(t, vol, newID("att"), 1, active)
	badID.AttachmentId = "a/b"
	if _, err := n.Stage(t.Context(), badID); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Stage with an invalid id = %v, want InvalidArgument", err)
	}

	long := filepath.Join(shortDir(t), strings.Repeat("d", 80))
	ln := newNodeIn(t, long)
	if _, err := ln.Stage(t.Context(), stageReq(t, vol, newID("att"), 1, active)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Stage with a socket path over 107 bytes = %v, want InvalidArgument", err)
	}
}

func TestFailedStageLeavesNoTrace(t *testing.T) {
	c := cephtest.Shared(t)
	vol, att := newVolume(t, nil), newID("att")
	dir := shortDir(t)
	n := newNodeIn(t, dir)
	good := stageReq(t, vol, att, 1, active)
	// Another user's key: the daemon cannot authenticate as att's user.
	wrong := proto.CloneOf(good)
	wrong.Connection = connFor(c, vol, c.NewUser(t, rbdconn.User(newID("other")), vol)).Proto()

	if _, err := n.Stage(t.Context(), wrong); status.Code(err) != codes.Unavailable {
		t.Fatalf("Stage with a wrong key = %v, want Unavailable", err)
	}
	if _, err := os.Stat(filepath.Join(dir, stagingsDir, att)); !os.IsNotExist(err) {
		t.Fatalf("a failed Stage left its directory: %v", err)
	}
	unstageLater(t, n, good)
	if _, err := n.Stage(t.Context(), good); err != nil {
		t.Fatalf("Stage after a failed one (no tombstone, no holder): %v", err)
	}
}

func TestPromote(t *testing.T) {
	vol := newVolume(t, nil)
	a, b := newID("att"), newID("att")
	n := newNodeIn(t, shortDir(t))
	ra, rb := stageReq(t, vol, a, 1, active), stageReq(t, vol, b, 2, target)
	unstageLater(t, n, ra)
	unstageLater(t, n, rb)
	if _, err := n.Stage(t.Context(), ra); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Stage(t.Context(), rb); err != nil {
		t.Fatalf("Stage of a migration target: %v", err)
	}
	for range 2 {
		if _, err := n.Promote(t.Context(), &volumenodev1alpha1.PromoteRequest{AttachmentId: b, VolumeId: vol, Epoch: 2}); err != nil {
			t.Fatalf("Promote (idempotent): %v", err)
		}
	}
	if _, err := n.Stage(t.Context(), ra); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("the superseded holder's re-Stage = %v, want STALE_EPOCH", err)
	}
	_, err := n.Promote(t.Context(), &volumenodev1alpha1.PromoteRequest{AttachmentId: newID("att"), VolumeId: vol, Epoch: 2})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("Promote of an unknown attachment = %v, want NotFound", err)
	}
}

func TestOrphanDirectoriesAreLeftAlone(t *testing.T) {
	dir := shortDir(t)
	orphan := filepath.Join(dir, stagingsDir, "att-orphan")
	if err := os.MkdirAll(orphan, 0o700); err != nil {
		t.Fatal(err)
	}
	newNodeIn(t, dir)
	if _, err := os.Stat(orphan); err != nil {
		t.Fatalf("New touched an orphan directory: %v", err)
	}
}

func TestIdentity(t *testing.T) {
	n := newNodeIn(t, shortDir(t))
	info, err := n.identity().GetInfo(context.Background(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.GetCapabilities()["eri.ectobase.dev/volume-drivers"] != "ceph-rbd" {
		t.Fatalf("capabilities %v", info.GetCapabilities())
	}
	if s := info.GetServices(); len(s) != 1 || s[0] != volumenodev1alpha1.VolumeNode_ServiceDesc.ServiceName {
		t.Fatalf("services %v", s)
	}
}

func TestTheKeyIsNeverLogged(t *testing.T) {
	data := ocitest.Pattern(1<<20, 53)
	vol, att := newVolume(t, data), newID("att")
	dir := shortDir(t)
	var logs bytes.Buffer
	opts := Options{StateDir: dir, Log: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))}
	n, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	req := stageReq(t, vol, att, 1, active)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	// A restart (re-adoption), a dead daemon's restart, and the Unstage.
	if n, err = New(opts); err != nil {
		t.Fatal(err)
	}
	if err := n.daemons[att].stop(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Unstage(t.Context(), &volumenodev1alpha1.UnstageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	if logs.Len() == 0 {
		t.Fatal("the node logged nothing")
	}
	if strings.Contains(logs.String(), string(req.GetConnection().GetCredential())) {
		t.Fatalf("the log carries the key: %s", logs.String())
	}
}

// stubbornDaemon is a stand-in qemu-storage-daemon that ignores SIGTERM: a
// shell that serves the staging's socket with a real daemon exporting img,
// and outlives the SIGTERM to its group.
func stubbornDaemon(t *testing.T, img string) string {
	t.Helper()
	script := filepath.Join(shortDir(t), "stubborn-qsd")
	body := `#!/bin/sh
trap "" TERM
for a in "$@"; do
	case "$a" in *addr.path=*) sock=$(printf '%s' "$a" | sed 's/.*addr.path=\([^,]*\).*/\1/') ;; esac
done
qemu-storage-daemon --blockdev driver=file,node-name=disk,filename=` + img + `,read-only=on \
	--export type=vhost-user-blk,id=e,node-name=disk,addr.type=unix,addr.path="$sock",writable=off &
while :; do sleep 0.05; done
`
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return script
}

func TestUnstageStopsWithinItsDeadline(t *testing.T) {
	dir := shortDir(t)
	img := filepath.Join(dir, "disk.raw")
	if err := os.WriteFile(img, make([]byte, 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	n, err := New(Options{StateDir: dir, QemuStorageDaemon: stubbornDaemon(t, img), StopTimeout: time.Minute, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	att := newID("att")
	conn := rbdconn.Connection{Pool: "rbd", Namespace: "vol-1", Image: "disk", MonHost: "[v2:127.0.0.1:1]", FSID: "f", Key: "secret-key-material"}
	req := &volumenodev1alpha1.StageRequest{AttachmentId: att, VolumeId: "vol-1", Epoch: 1, Mode: active, Connection: conn.Proto()}
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	pid := n.daemonPID(att)
	t.Cleanup(func() { _ = syscall.Kill(-pid, syscall.SIGKILL) })

	// The caller's deadline is far shorter than StopTimeout: the daemon is
	// SIGKILLed in time, as a conformance cleanup (at least 10s) needs.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	start := time.Now()
	if _, err := n.Unstage(ctx, &volumenodev1alpha1.UnstageRequest{AttachmentId: att, VolumeId: "vol-1", Epoch: 1}); err != nil {
		t.Fatalf("Unstage: %v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("Unstage took %v, past its 2s deadline", took)
	}
	// The script and the daemon it runs: the whole process group is gone.
	waitServing(t, dir, 0)
}

// TestStageTakesAReissuedKey: after Fence (the user deleted, the daemon
// blocklisted) and Unfence, a re-Publish of the same attachment issues a
// new key: the user is new. The repeated Stage, identical but for the key,
// restarts the daemon with it instead of answering CONFLICT.
func TestStageTakesAReissuedKey(t *testing.T) {
	c := cephtest.Shared(t)
	data := ocitest.Pattern(1<<20, 52)
	vol, att := newVolume(t, data), newID("att")
	n := newNodeIn(t, shortDir(t))
	req := stageReq(t, vol, att, 1, active)
	unstageLater(t, n, req)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	pid := n.daemonPID(att)
	if err := c.RemoveUser(rbdconn.User(att)); err != nil {
		t.Fatal(err)
	}
	again := stageReq(t, vol, att, 1, active)
	if bytes.Equal(again.GetConnection().GetCredential(), req.GetConnection().GetCredential()) {
		t.Fatal("the re-created user has the old key")
	}
	resp, err := n.Stage(t.Context(), again)
	if err != nil {
		t.Fatalf("Stage with the re-issued key: %v", err)
	}
	if n.daemonPID(att) == pid {
		t.Fatal("the daemon still runs with the old key")
	}
	if got := readSocket(t, resp.GetDevice().GetVhostUserBlkSocket(), len(data)); !bytes.Equal(got, data) {
		t.Fatal("the restarted daemon serves other bytes")
	}
	// A restart keeps the new key's digest: the same Stage is idempotent.
	if _, err := newNodeIn(t, n.opts.StateDir).Stage(t.Context(), again); err != nil {
		t.Fatalf("the restarted node's repeated Stage: %v", err)
	}
	changed := proto.CloneOf(again)
	changed.Epoch = 2
	_, err = n.Stage(t.Context(), changed)
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Stage with another epoch = %v, want CONFLICT", err)
	}
}

// TestStageKeepsTheDaemonForAKeyThatFails: a repeated Stage with another
// key restarted the daemon with it whatever the key; one that does not
// work left the attachment without a daemon. The new key is probed first:
// one that does not open the volume is CONFLICT, and the daemon keeps
// serving with the key it has.
func TestStageKeepsTheDaemonForAKeyThatFails(t *testing.T) {
	c := cephtest.Shared(t)
	data := ocitest.Pattern(1<<20, 53)
	vol, att := newVolume(t, data), newID("att")
	dir := shortDir(t)
	n := newNodeIn(t, dir)
	req := stageReq(t, vol, att, 1, active)
	unstageLater(t, n, req)
	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	pid := n.daemonPID(att)
	// Another user's key: the attachment's user does not accept it.
	wrong := proto.CloneOf(req)
	wrong.Connection = connFor(c, vol, c.NewUser(t, rbdconn.User(newID("other")), vol)).Proto()
	_, err = n.Stage(t.Context(), wrong)
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Stage with a key that does not work = %v, want CONFLICT", err)
	}
	if strings.Contains(err.Error(), string(wrong.GetConnection().GetCredential())) {
		t.Fatal("the error shows the key")
	}
	if got := n.daemonPID(att); got != pid {
		t.Fatalf("the daemon is %d, want the old one, %d", got, pid)
	}
	if got := readSocket(t, resp.GetDevice().GetVhostUserBlkSocket(), len(data)); !bytes.Equal(got, data) {
		t.Fatal("the kept daemon serves other bytes")
	}
	waitServing(t, filepath.Join(dir, stagingsDir, att, probeSocket), 0)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatalf("the Stage with the working key, again: %v", err)
	}
}
