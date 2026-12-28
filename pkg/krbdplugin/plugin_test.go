// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

const (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
)

func newID(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// runDir is the RunDir that goes with the state directory dir.
func runDir(dir string) string { return dir + ".run" }

// loseRecords is the suites' LoseRecords: the plugin starts without dir's state,
// and back starts it with the same state again.
func loseRecords(t *testing.T, dir string, start func()) (back func()) {
	t.Helper()
	file := filepath.Join(dir, stateFile)
	kept, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	start()
	return func() {
		if err := os.WriteFile(file, kept, 0o600); err != nil {
			t.Fatal(err)
		}
		start()
	}
}

// fakePlugin is a Plugin on a fake kernel.
func fakePlugin(t testing.TB, dir string, k *fakeKernel) *Plugin {
	t.Helper()
	n, err := New(Options{StateDir: dir, RunDir: runDir(dir), Log: slog.New(slog.DiscardHandler), kernel: k, sys: k.sys(), dm: k.dm, bootID: k.bootID, busyGrace: fakeBusyGrace})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.background.Wait)
	return n
}

// liveOver checks that the dm device of attachment att runs over mapping id, and
// that path is its node.
func liveOver(t testing.TB, k *fakeKernel, att string, id int, path string) {
	t.Helper()
	d, ok := k.dm.state(dmName(att))
	if !ok || d.suspended || d.live == nil || *d.live != linearOver(fakeDev(id), fakeSize/512) || path != k.dm.Path(dmName(att)) {
		t.Fatalf("the staged device %s: %+v (exists %v), want it to run over mapping %d", path, d, ok, id)
	}
}

// fakeKey is a cephx-key-shaped secret.
func fakeKey() string {
	b := make([]byte, 28)
	_, _ = rand.Read(b)
	return base64.StdEncoding.EncodeToString(b)
}

// fakeReq is a Stage request on a fake cluster.
// fakeAddress is the address of every fake credential.
var fakeAddress = netip.MustParseAddr("100::9")

func fakeReq(vol, att string, epoch int64, mode corev1alpha1.GrantMode) *volumepluginv1alpha1.StageRequest {
	conn := rbdconn.Connection{Pool: "rbd", Namespace: vol, Image: "disk", MonHost: "[v2:192.0.2.1:3300,v1:192.0.2.1:6789]", FSID: "f5c7a5d6-1a7e-4b52-9a4e-2f1d7a9b0c11", User: rbdconn.User(att, 1), Key: fakeKey(), Address: fakeAddress}
	return &volumepluginv1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch, Mode: mode, Host: eritest.Incarnation("h"), Connection: conn.Proto()}
}

func device(t testing.TB, resp *volumepluginv1alpha1.StageResponse) string {
	t.Helper()
	p := resp.GetDevice().GetBlockPath()
	if p == "" {
		t.Fatalf("Stage returned %v, want a block_path", resp.GetDevice())
	}
	return p
}

func TestStageMapsOnceAndAgain(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	first, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	again, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if device(t, first) != device(t, again) || k.mapCalls != 1 {
		t.Fatalf("a repeated Stage: %s then %s, %d maps", device(t, first), device(t, again), k.mapCalls)
	}
	s, _ := k.spec(0)
	if s.User != rbdconn.User(req.GetAttachmentId(), 1) || s.ReadOnly || s.Conn.Namespace != req.GetVolumeId() {
		t.Fatalf("mapped %s as %s, read-only %v", s.Conn.Handle(), s.User, s.ReadOnly)
	}
	if fi, err := os.Stat(device(t, first)); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the device: %v, %v; want mode 0600", fi.Mode(), err)
	}
	liveOver(t, k, req.GetAttachmentId(), 0, device(t, first))
}

func TestStageReadOnly(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	req.ReadOnly = true
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if s, _ := k.spec(0); !s.ReadOnly {
		t.Fatal("a read-only staging was mapped read-write")
	}
	rw := fakeReq(req.GetVolumeId(), req.GetAttachmentId(), 1, active)
	rw.Connection = req.GetConnection()
	if _, err := n.Stage(t.Context(), rw); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("the same attachment read-write: %v, want CONFLICT", err)
	}
	// The mapping went away behind the node's back: the next Stage maps again.
	if err := k.Unmap(0, func() {}); err != nil {
		t.Fatal(err)
	}
	if resp, err := n.Stage(t.Context(), req); err != nil || k.count() != 1 || device(t, resp) != k.Device(1) {
		t.Fatalf("Stage after the mapping vanished: %v, %v, %d mappings", resp, err, k.count())
	}
}

func TestStageRefuses(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	enc := fakeReq(newID("vol"), newID("att"), 1, active)
	enc.Encryption = &corev1alpha1.AtRestKey{KeyId: "k"}
	if _, err := n.Stage(t.Context(), enc); eristatus.Reason(err) != eristatus.ReasonUnsupported {
		t.Errorf("encryption: %v, want UNSUPPORTED", err)
	}
	v1 := fakeReq(newID("vol"), newID("att"), 1, active)
	conn, _ := rbdconn.Parse(v1.GetConnection())
	conn.MonHost = "[v1:192.0.2.1:6789]"
	v1.Connection = conn.Proto()
	if _, err := n.Stage(t.Context(), v1); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a msgr1-only cluster: %v, want InvalidArgument", err)
	}
	k.mapErr = errENXIO
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	if _, err := n.Stage(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("an image with a feature the kernel lacks: %v, want FailedPrecondition", err)
	}
	k.mapErr = keyRefused(fmt.Errorf("%w: %w", errAddKey, syscall.EINVAL), rbdconn.KeyTypeAES256K, 32)
	if _, err := n.Stage(t.Context(), req); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "--attachment-key-type") {
		t.Errorf("an aes256k key the kernel refuses: %v, want FailedPrecondition naming --attachment-key-type", err)
	}
	// The failed Stage did not tombstone the attachment.
	k.mapErr = nil
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Errorf("Stage after a failed map: %v", err)
	}
}

func TestRestartReadopts(t *testing.T) {
	k := newFakeKernel(t)
	dir := t.TempDir()
	n := fakePlugin(t, dir, k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	// A mapping no staging names, of another attachment.
	if _, err := k.Map(t.Context(), mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "x", Image: "disk", MonHost: "192.0.2.1", Address: fakeAddress}, User: "ecto-orphan"}); err != nil {
		t.Fatal(err)
	}
	n2 := fakePlugin(t, dir, k)
	again, err := n2.Stage(t.Context(), req)
	if err != nil || device(t, again) != device(t, resp) || k.mapCalls != 2 {
		t.Fatalf("Stage after a restart: %v, %v; %d maps", again, err, k.mapCalls)
	}
	if k.count() != 2 {
		t.Fatalf("the orphan mapping was touched: %d mappings", k.count())
	}
	data, _ := os.ReadFile(filepath.Join(dir, stateFile))
	key, _ := rbdconn.Parse(req.GetConnection())
	if strings.Contains(string(data), key.Key) {
		t.Fatal("node.json holds the key")
	}
}

func TestCrashBetweenMapAndRecord(t *testing.T) {
	k := newFakeKernel(t)
	dir := t.TempDir()
	n := fakePlugin(t, dir, k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	// The state a crash after the map, before the record, leaves: a
	// pending staging, and its mapping.
	bare, digest := withoutKey(req)
	if err := n.tracker.Acquire(req.GetVolumeId(), req.GetAttachmentId(), 1, subject.Active); err != nil {
		t.Fatal(err)
	}
	if err := n.update(func() { n.stagings[req.GetAttachmentId()] = pendingStaging(bare, digest); n.recordOf(req) }); err != nil {
		t.Fatal(err)
	}
	conn, _ := rbdconn.Parse(req.GetConnection())
	if _, err := k.Map(t.Context(), mapSpec{Conn: conn, User: rbdconn.User(req.GetAttachmentId(), 1)}); err != nil {
		t.Fatal(err)
	}
	n2 := fakePlugin(t, dir, k)
	if _, err := n2.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if k.count() != 1 || k.mapCalls != 1 {
		t.Fatalf("the retried Stage mapped again: %d mappings, %d maps", k.count(), k.mapCalls)
	}
	if n2.stagings[req.GetAttachmentId()].pending {
		t.Fatal("the staging is still pending")
	}
}

func TestReissuedKey(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	conn, _ := rbdconn.Parse(req.GetConnection())
	conn.User, conn.Key = rbdconn.User(req.GetAttachmentId(), 2), fakeKey()
	reissued := fakeReq(req.GetVolumeId(), req.GetAttachmentId(), 1, active)
	reissued.Connection = conn.Proto()

	// In use: the mapping keeps its key.
	k.dm.setOpen(dmName(req.GetAttachmentId()), true)
	if _, err := n.Stage(t.Context(), reissued); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("a re-issued key while the device is open: %v, want CONFLICT", err)
	}
	if _, ok := k.spec(0); !ok {
		t.Fatal("the open mapping was removed")
	}
	// Not in use: mapped again with the new key.
	k.dm.setOpen(dmName(req.GetAttachmentId()), false)
	resp, err := n.Stage(t.Context(), reissued)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := k.spec(0); ok || k.count() != 1 {
		t.Fatal("the old mapping stayed")
	}
	if s, _ := k.spec(1); s.User != conn.User || s.Conn.Key != conn.Key {
		t.Fatalf("the new mapping: %s, the new key %v", s.Conn.Handle(), s.Conn.Key == conn.Key)
	}
	liveOver(t, k, req.GetAttachmentId(), 1, device(t, resp))
}

// TestStageChecksTheCredentialsUser: a credential of another attachment's
// user is refused: the mapping would never be found as the attachment's.
func TestStageChecksTheCredentialsUser(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	req.Connection = fakeReq(req.GetVolumeId(), newID("att"), 1, active).GetConnection()
	if _, err := n.Stage(t.Context(), req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Stage with another attachment's credential: %v, want InvalidArgument", err)
	}
	if k.count() != 0 {
		t.Fatal("it mapped")
	}
}

func TestUnstage(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	un := &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: 1}
	k.dm.setOpen(dmName(req.GetAttachmentId()), true)
	if _, err := n.Unstage(t.Context(), un); status.Code(err) != codes.Unavailable {
		t.Fatalf("Unstage of an open device: %v, want Unavailable", err)
	}
	k.dm.setOpen(dmName(req.GetAttachmentId()), false)
	for range 2 {
		if _, err := n.Unstage(t.Context(), un); err != nil {
			t.Fatal(err)
		}
	}
	if k.count() != 0 {
		t.Fatal("the mapping stayed")
	}
	if _, err := n.Stage(t.Context(), req); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Stage of an unstaged attachment: %v, want CONFLICT", err)
	}
	// A mapping of a lost state's attachment is unmapped all the same.
	lost := newID("att")
	if _, err := k.Map(t.Context(), mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "192.0.2.1", Address: fakeAddress}, User: rbdconn.User(lost, 1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: lost, VolumeId: "v", Epoch: 1}); err != nil || k.count() != 0 {
		t.Fatalf("Unstage of a lost staging: %v, %d mappings", err, k.count())
	}
}

func TestDeviceGroup(t *testing.T) {
	k := newFakeKernel(t)
	gid := os.Getgid()
	n, err := New(Options{StateDir: t.TempDir(), RunDir: t.TempDir(), DeviceGroup: strconv.Itoa(gid), Log: slog.New(slog.DiscardHandler), kernel: k, sys: k.sys(), dm: k.dm})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := n.Stage(t.Context(), fakeReq(newID("vol"), newID("att"), 1, active))
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(device(t, resp))
	if err != nil || fi.Mode().Perm() != 0o660 {
		t.Fatalf("the device: %v, %v; want mode 0660", fi.Mode(), err)
	}
}

// pendingStaging is a staging whose Stage has not mapped yet.
func pendingStaging(bare *volumepluginv1alpha1.StageRequest, digest string) *staging {
	s := &staging{req: bare, keySHA256: digest, pending: true}
	if !bare.GetReadOnly() {
		s.dm = &dmState{Name: dmName(bare.GetAttachmentId()), UUID: dmUUID(bare.GetAttachmentId())}
	}
	return s
}

// pendingWithMapping makes the state a crash after the map, before the
// record, leaves: a pending staging of req (its key's digest persisted),
// and a mapping of its image by its user, read-only as given.
func pendingWithMapping(t *testing.T, n *Plugin, k *fakeKernel, req *volumepluginv1alpha1.StageRequest, readOnly bool) int {
	t.Helper()
	bare, digest := withoutKey(req)
	if err := n.tracker.Acquire(req.GetVolumeId(), req.GetAttachmentId(), 1, subject.Active); err != nil {
		t.Fatal(err)
	}
	if err := n.update(func() { n.stagings[req.GetAttachmentId()] = pendingStaging(bare, digest); n.recordOf(req) }); err != nil {
		t.Fatal(err)
	}
	conn, _ := rbdconn.Parse(req.GetConnection())
	id, err := k.Map(t.Context(), mapSpec{Conn: conn, User: rbdconn.User(req.GetAttachmentId(), 1), ReadOnly: readOnly})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// TestAdoptedMappingIsShared: an adopted mapping gets the device's mode
// (and group) as a new one does.
func TestAdoptedMappingIsShared(t *testing.T) {
	k := newFakeKernel(t)
	dir := t.TempDir()
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	req.ReadOnly = true
	id := pendingWithMapping(t, fakePlugin(t, dir, k), k, req, true)
	if fi, err := os.Stat(k.Device(id)); err != nil || fi.Mode().Perm() != 0o644 {
		t.Fatalf("the kernel's device: %v, %v; want mode 0644", fi.Mode(), err)
	}
	resp, err := fakePlugin(t, dir, k).Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if device(t, resp) != k.Device(id) || k.mapCalls != 1 {
		t.Fatalf("Stage did not adopt %s: %s, %d maps", k.Device(id), device(t, resp), k.mapCalls)
	}
	if fi, err := os.Stat(k.Device(id)); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the adopted device: %v, %v; want mode 0600", fi.Mode(), err)
	}
}

// TestAdoptionChecksReadOnly: a mapping read-write where the staging is
// read-only is not adopted: it is made again, read-only.
func TestAdoptionChecksReadOnly(t *testing.T) {
	k := newFakeKernel(t)
	dir := t.TempDir()
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	req.ReadOnly = true
	old := pendingWithMapping(t, fakePlugin(t, dir, k), k, req, false)
	resp, err := fakePlugin(t, dir, k).Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := k.spec(old); ok || k.count() != 1 || k.mapCalls != 2 {
		t.Fatalf("the read-write mapping stayed: %d mappings, %d maps", k.count(), k.mapCalls)
	}
	if s, _ := k.spec(1); !s.ReadOnly || device(t, resp) != k.Device(1) {
		t.Fatalf("the new mapping: read-only %v, %s", s.ReadOnly, device(t, resp))
	}
}

// TestMappingWithoutRecordIsRemapped: a mapping of the attachment's user
// that no staging records (its key unknown) is not adopted: it is made
// again with the Stage's key, and is CONFLICT while it is open.
func TestMappingWithoutRecordIsRemapped(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	conn, _ := rbdconn.Parse(req.GetConnection())
	conn.Key = fakeKey()
	if _, err := k.Map(t.Context(), mapSpec{Conn: conn, User: rbdconn.User(req.GetAttachmentId(), 1)}); err != nil {
		t.Fatal(err)
	}
	k.setOpen(0, true)
	if _, err := n.Stage(t.Context(), req); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Stage over an open mapping without a record: %v, want CONFLICT", err)
	}
	if _, ok := k.spec(0); !ok {
		t.Fatal("the open mapping was removed")
	}
	k.setOpen(0, false)
	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := k.spec(0); ok || k.count() != 1 || k.mapCalls != 2 {
		t.Fatalf("the mapping was adopted: %d mappings, %d maps", k.count(), k.mapCalls)
	}
	liveOver(t, k, req.GetAttachmentId(), 1, device(t, resp))
	want, _ := rbdconn.Parse(req.GetConnection())
	if s, _ := k.spec(1); s.Conn.Key != want.Key {
		t.Fatal("the new mapping does not have the Stage's key")
	}
}

// TestCrashBeforeUnrecordedMappingIsRemoved: a mapping without a record
// (a lost state's, of another key) and an agent that dies before it
// removes it: the next Stage, after a restart, does not adopt the other
// key's mapping.
func TestCrashBeforeUnrecordedMappingIsRemoved(t *testing.T) {
	k := newFakeKernel(t)
	dir := t.TempDir()
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	conn, _ := rbdconn.Parse(req.GetConnection())
	conn.Key = fakeKey()
	if _, err := k.Map(t.Context(), mapSpec{Conn: conn, User: rbdconn.User(req.GetAttachmentId(), 1)}); err != nil {
		t.Fatal(err)
	}
	k.unmapCrash = true
	if _, err := fakePlugin(t, dir, k).Stage(t.Context(), req); err == nil || !strings.Contains(err.Error(), errCrash.Error()) {
		t.Fatalf("Stage did not crash in Unmap: %v", err)
	}
	k.unmapCrash = false
	resp, err := fakePlugin(t, dir, k).Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := k.spec(0); ok || k.count() != 1 {
		t.Fatalf("the other key's mapping was adopted: %d mappings", k.count())
	}
	liveOver(t, k, req.GetAttachmentId(), 1, device(t, resp))
	want, _ := rbdconn.Parse(req.GetConnection())
	if s, _ := k.spec(1); s.Conn.Key != want.Key {
		t.Fatal("the new mapping does not have the Stage's key")
	}
}

// TestMapThenFail: a Map that made the mapping but failed leaves it to the
// next Stage, which makes it again (its record was forgotten).
func TestMapThenFail(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	k.mapThenFail = errors.New("the device did not appear")
	if _, err := n.Stage(t.Context(), req); status.Code(err) != codes.Unavailable {
		t.Fatalf("Stage: %v, want Unavailable", err)
	}
	k.mapThenFail = nil
	resp, err := n.Stage(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if k.count() != 1 || k.mapCalls != 2 {
		t.Fatalf("after a failed map: %d mappings, %d maps", k.count(), k.mapCalls)
	}
	liveOver(t, k, req.GetAttachmentId(), 1, device(t, resp))
}

// TestRestartLogsReadoption: a restarted node finds a staging's mapping
// from its stored request, which has no key.
func TestRestartLogsReadoption(t *testing.T) {
	k := newFakeKernel(t)
	dir := t.TempDir()
	if _, err := fakePlugin(t, dir, k).Stage(t.Context(), fakeReq(newID("vol"), newID("att"), 1, active)); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	if _, err := New(Options{StateDir: dir, RunDir: runDir(dir), Log: slog.New(slog.NewTextHandler(&logs, nil)), kernel: k, sys: k.sys(), dm: k.dm, bootID: k.bootID}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "found a staging's device") || strings.Contains(logs.String(), "is gone") {
		t.Fatalf("the restart's log:\n%s", logs.String())
	}
}

// TestTheClientStatesItsAddress: a mapping whose client states another address than
// the credential's is not used: the provider's block would not reach it.
func TestTheClientStatesItsAddress(t *testing.T) {
	k := newFakeKernel(t)
	n := fakePlugin(t, t.TempDir(), k)
	req := fakeReq(newID("vol"), newID("att"), 1, active)
	if _, err := n.Stage(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	k.set(func() {
		for id, m := range k.maps {
			m.stated = netip.MustParseAddr("192.0.2.9")
			k.maps[id] = m
		}
	})
	if _, err := n.Stage(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Stage beside a mapping whose client states another address: %v, want FailedPrecondition", err)
	}
}
