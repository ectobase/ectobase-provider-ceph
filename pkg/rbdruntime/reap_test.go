// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// snapshotsOf is what a tenant's snapshots pin: it writes the image's
// first data object, makes n snapshots with its key (addSnapshots: what
// librbd's snapshot create does, faster), and writes the object again,
// cloning it. It returns the snapshot ids and the object.
func snapshotsOf(t *testing.T, tio *rados.IOContext, id string, n int) (ids []uint64, oid string) {
	t.Helper()
	write := func(b string) *rbd.Image {
		img, err := rbd.OpenImage(tio, ImageName, rbd.NoSnapshot)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := img.WriteAt([]byte(b), 0); err != nil {
			t.Fatal(err)
		}
		return img
	}
	if err := write("before").Close(); err != nil {
		t.Fatal(err)
	}
	imageID := imageIDOf(t, id)
	addSnapshots(t, tio, imageID, n)
	img := write("after")
	defer func() { _ = img.Close() }()
	snaps, err := img.GetSnapshotNames()
	if err != nil || len(snaps) != n {
		t.Fatalf("the tenant's image has snapshots %v (%v), want %d", snaps, err, n)
	}
	for _, s := range snaps {
		ids = append(ids, s.Id)
	}
	return ids, "rbd_data." + imageID + ".0000000000000000"
}

// expectNoSnapshots waits until volume id's image has no snapshots, and
// the pool none of ids.
func expectNoSnapshots(t *testing.T, id, oid string, ids []uint64, within time.Duration, what string) {
	t.Helper()
	aio := adminIOContext(t, id)
	deadline := time.Now().Add(within)
	for snapshotCount(t, aio) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("the tenant's snapshots outlived %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
	expectSnapsRemoved(t, aio, oid, ids)
}

// TestPublishUnpublishAndFenceReapSnapshots: no cap refuses a holder's
// snapshots, and each pins data in the pool every volume shares; ectobase
// makes none. Publish, Unpublish and Fence remove every snapshot of the
// volume's image, and their ids from the pool.
func TestPublishUnpublishAndFenceReapSnapshots(t *testing.T) {
	cfg := testConfig(t)
	cfg.SnapshotReapInterval = -1
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	att, conn := tenant(t, rt, id)
	tio := tenantIOContext(t, conn, id)

	ids, oid := snapshotsOf(t, tio, id, 20)
	next := publishReq(newAttachmentID(), id, 2, active)
	t.Cleanup(func() { _ = unpublish(rt, next.GetAttachmentId(), id) })
	if _, err := rt.Publish(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	expectNoSnapshots(t, id, oid, ids, 0, "a Publish")

	ids, oid = snapshotsOf(t, tio, id, 20)
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}
	expectNoSnapshots(t, id, oid, ids, 5*time.Second, "an Unpublish")

	conn, err := cephtest.Shared(t).ConnectAs(rbdconn.User(next.GetAttachmentId(), 1), secretOf(authorize(t, rt, bindReq(next))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	ids, oid = snapshotsOf(t, tenantIOContext(t, conn, id), id, 20)
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 2}); err != nil {
		t.Fatal(err)
	}
	expectNoSnapshots(t, id, oid, ids, 0, "a Fence")
}

// TestSnapshotsAreReapedPeriodically: a holder that snapshots between the
// verbs loses its snapshots within Config.SnapshotReapInterval.
func TestSnapshotsAreReapedPeriodically(t *testing.T) {
	cfg := testConfig(t)
	cfg.SnapshotReapInterval = 500 * time.Millisecond
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	_, conn := tenant(t, rt, id)
	ids, oid := snapshotsOf(t, tenantIOContext(t, conn, id), id, 20)
	expectNoSnapshots(t, id, oid, ids, 20*time.Second, "the reaper's interval")
}
