// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// Every read-write mapping is exclusive (CW.1, design §4.24): its
// compatibility with what a mapping is used for, on krbd.

// lockOwners returns the owners of volume vol's image's exclusive lock,
// as the admin sees them ("client.<gid>").
func lockOwners(t testing.TB, vol string) []string {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(vol)
	img, err := rbd.OpenImageReadOnly(ioctx, cephtest.Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	_, lockers, err := img.ListLockers()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range lockers {
		out = append(out, l.Client)
	}
	return out
}

// sysfs reads attribute f of krbd device id ("N" of /dev/rbdN).
func sysfs(t testing.TB, id, f string) string {
	t.Helper()
	b, err := os.ReadFile("/sys/bus/rbd/devices/" + id + "/" + f)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

// ownedBy checks that krbd device id's client is the only owner of vol's
// lock.
func ownedBy(t testing.TB, vol, id string) {
	t.Helper()
	want := "client." + strings.TrimPrefix(sysfs(t, id, "client_id"), "client")
	if got := lockOwners(t, vol); len(got) != 1 || got[0] != want {
		t.Fatalf("the lock of %s is owned by %v, want %s (rbd%s)", vol, got, want, id)
	}
}

// TestKrbdExclusiveMaps: an ordinary attach maps exclusive and takes the
// lock at once; a second read-write mapping of the mapped image, by
// another host's agent, is refused (CONFLICT) at its one try and leaves
// no mapping, the first writing on; a restarted agent re-adopts the
// mapping, which keeps the lock; a detach releases it; the volume then
// maps on the other host (an offline migration) with the data.
func TestKrbdExclusiveMaps(t *testing.T) {
	requireKrbd(t)
	c := cephtest.Shared(t)
	vol := newVolume(t, nil)
	n1, dir1 := newPlugin(t)
	a := stageReq(t, vol, newID("att"), 1, active, false)
	unstageLater(t, n1, a)
	resp, err := n1.Stage(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	path := device(t, resp)
	id, _ := verifyDevice(t, path, c.Pool, vol, cephtest.Image)
	if !strings.Contains(sysfs(t, id, "config_info"), ",exclusive") {
		t.Fatalf("the read-write mapping is not exclusive: %s", sysfs(t, id, "config_info"))
	}
	ownedBy(t, vol, id)
	d := openDev(t, path, false)
	if _, err := d.WriteAt(pattern(1), 0); err != nil {
		t.Fatal(err)
	}

	n2, _ := newPlugin(t)
	b := stageReq(t, vol, newID("att"), 2, active, false)
	unstageLater(t, n2, b)
	start := time.Now()
	_, err = n2.Stage(t.Context(), b)
	if eristatus.Reason(err) != eristatus.ReasonConflict || !strings.Contains(err.Error(), "exclusive lock") {
		t.Fatalf("a second read-write Stage of the mapped image: %v, want CONFLICT", err)
	}
	t.Logf("the second read-write Stage was refused in %v: %v", time.Since(start), err)
	if ms, _ := n2.mappingsOf(b.GetAttachmentId()); len(ms) != 0 {
		t.Fatalf("the refused Stage left the mappings %+v", ms)
	}
	if _, err := d.WriteAt(pattern(2), 64<<10); err != nil {
		t.Fatalf("the first mapping's write after the refused one: %v", err)
	}
	ownedBy(t, vol, id)

	// The agent restarts: the mapping, and its lock, outlive it.
	n1, err = New(Options{StateDir: dir1, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if again, err := n1.Stage(t.Context(), a); err != nil || device(t, again) != path {
		t.Fatalf("Stage after the restart: %v, %v", again, err)
	}
	if _, err := d.WriteAt(pattern(3), 128<<10); err != nil {
		t.Fatal(err)
	}
	ownedBy(t, vol, id)

	// Detach: the lock goes with the mapping.
	_ = d.Close()
	if _, err := n1.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: a.GetAttachmentId(), VolumeId: vol, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	if got := lockOwners(t, vol); len(got) != 0 {
		t.Fatalf("the lock after the detach: %v", got)
	}
	// Offline migration: the other host maps it now.
	resp, err = n2.Stage(t.Context(), b)
	if err != nil {
		t.Fatalf("Stage on the other host after the detach: %v", err)
	}
	path = device(t, resp)
	id, _ = verifyDevice(t, path, c.Pool, vol, cephtest.Image)
	ownedBy(t, vol, id)
	d2 := openDev(t, path, false)
	got := make([]byte, 64<<10)
	for i, off := range []int64{0, 64 << 10, 128 << 10} {
		if _, err := d2.ReadAt(got, off); err != nil || !bytes.Equal(got, pattern(byte(i+1))) {
			t.Fatalf("the other host reads at %d: %v", off, err)
		}
	}
	if _, err := d2.WriteAt(pattern(4), 0); err != nil {
		t.Fatal(err)
	}
}

// TestKrbdManyExclusiveVolumes: a host maps many volumes read-write, each
// exclusive, each its own client and lock owner, all writing.
func TestKrbdManyExclusiveVolumes(t *testing.T) {
	requireKrbd(t)
	c := cephtest.Shared(t)
	n, _ := newPlugin(t)
	type staged struct {
		vol, id string
		d       interface {
			WriteAt([]byte, int64) (int, error)
		}
	}
	var all []staged
	clients := map[string]bool{}
	for range 8 {
		vol := newVolume(t, nil)
		req := stageReq(t, vol, newID("att"), 1, active, false)
		unstageLater(t, n, req)
		resp, err := n.Stage(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := verifyDevice(t, device(t, resp), c.Pool, vol, cephtest.Image)
		clients[sysfs(t, id, "client_id")] = true
		all = append(all, staged{vol, id, openDev(t, device(t, resp), false)})
	}
	if len(clients) != len(all) {
		t.Fatalf("%d volumes share %d clients", len(all), len(clients))
	}
	for round := range 3 {
		for i, s := range all {
			if _, err := s.d.WriteAt(pattern(byte(10*round+i)), int64(round)<<16); err != nil {
				t.Fatalf("volume %d's write: %v", i, err)
			}
			ownedBy(t, s.vol, s.id)
		}
	}
}

// TestKrbdExpandWhileMapped: an exclusive read-write mapping never gives
// its lock up, and librbd grows an image only under it: ExpandVolume of a
// mapped volume is CONFLICT (core retries it after its resync interval),
// the mapping writing on; once unstaged it grows, and a new mapping has
// the new size and the data.
func TestKrbdExpandWhileMapped(t *testing.T) {
	requireKrbd(t)
	c := cephtest.Shared(t)
	rt, err := rbdruntime.New(rbdruntime.Config{ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(), Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
	ctx := t.Context()
	vol, att := newID("vol"), newID("att")
	if _, err := vr.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: vol, SizeBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = vr.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
	})
	pub, err := eritest.PublishBound(ctx, vr, &volumeruntimev1alpha1.PublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: active}, "host-A", eritest.HostAddr(t, c.MonHost))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = vr.Unpublish(context.Background(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1})
	})
	n, _ := newPlugin(t)
	req := &volumepluginv1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: active, Connection: pub.GetConnection()}
	unstageLater(t, n, req)
	resp, err := n.Stage(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := verifyDevice(t, device(t, resp), c.Pool, vol, cephtest.Image)
	d := openDev(t, device(t, resp), false)
	if _, err := d.WriteAt(pattern(1), 0); err != nil {
		t.Fatal(err)
	}
	grow := func() error {
		_, err := vr.ExpandVolume(ctx, &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: vol, SizeBytes: 32 << 20})
		return err
	}
	if err := grow(); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("ExpandVolume while mapped read-write: %v, want CONFLICT", err)
	}
	if _, err := d.WriteAt(pattern(2), 64<<10); err != nil {
		t.Fatalf("the mapping's write after the refused expand: %v", err)
	}
	ownedBy(t, vol, id)

	_ = d.Close()
	if _, err := n.Unstage(ctx, &volumepluginv1alpha1.UnstageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	if err := grow(); err != nil {
		t.Fatalf("ExpandVolume once unstaged: %v", err)
	}
	att2 := newID("att")
	pub, err = eritest.PublishBound(ctx, vr, &volumeruntimev1alpha1.PublishRequest{AttachmentId: att2, VolumeId: vol, Epoch: 2, Mode: active}, "host-A", eritest.HostAddr(t, c.MonHost))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = vr.Unpublish(context.Background(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att2, VolumeId: vol, Epoch: 2})
	})
	req2 := &volumepluginv1alpha1.StageRequest{AttachmentId: att2, VolumeId: vol, Epoch: 2, Mode: active, Connection: pub.GetConnection()}
	unstageLater(t, n, req2)
	resp, err = n.Stage(ctx, req2)
	if err != nil {
		t.Fatal(err)
	}
	id, _ = verifyDevice(t, device(t, resp), c.Pool, vol, cephtest.Image)
	if got := sysfs(t, id, "size"); got != "33554432" {
		t.Fatalf("the new mapping's size %s, want 32 MiB", got)
	}
	d = openDev(t, device(t, resp), false)
	got := make([]byte, 64<<10)
	if _, err := d.ReadAt(got, 64<<10); err != nil || !bytes.Equal(got, pattern(2)) {
		t.Fatalf("the data after the expand: %v", err)
	}
	if _, err := d.WriteAt(pattern(3), 20<<20); err != nil {
		t.Fatalf("a write past the old size: %v", err)
	}
}
