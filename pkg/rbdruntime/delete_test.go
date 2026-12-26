// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

// addSnapshots makes n snapshots of the image imageID in ioctx's
// namespace the way a tenant's key can, fast: it allocates the snapshot ids
// all at once (the monitors fold them into one OSD map; librbd's snapshot
// create waits for one map per snapshot, a second each), then adds them to
// the image's header with cls_rbd's snapshot_add. librbd lists them as
// snapshots of the image.
func addSnapshots(t testing.TB, ioctx *rados.IOContext, imageID string, n int) {
	t.Helper()
	ids := make([]uint64, n)
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, ret := createSnapID(ioctx)
			if ret != 0 {
				errs <- fmt.Errorf("allocating a snapshot id: errno %d", -ret)
			}
			ids[i] = id
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	slices.Sort(ids)
	for i, id := range ids {
		name := fmt.Sprintf("tenant-%d", i)
		in := binary.LittleEndian.AppendUint32(nil, uint32(len(name)))
		in = append(in, name...)
		in = binary.LittleEndian.AppendUint64(in, id)
		op := rados.CreateWriteOp()
		op.Exec("rbd", "snapshot_add", in)
		err := op.Operate(ioctx, "rbd_header."+imageID, rados.OperationNoFlag)
		op.Release()
		if err != nil {
			t.Fatalf("adding snapshot %d to the header: %v", id, err)
		}
	}
}

// snapshotCount is the number of snapshots librbd lists for volume id's
// image.
func snapshotCount(t testing.TB, ioctx *rados.IOContext) int {
	t.Helper()
	img, err := rbd.OpenImageReadOnly(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	snaps, err := img.GetSnapshotNames()
	if err != nil {
		t.Fatal(err)
	}
	return len(snaps)
}

// adminIOContext is client.admin's I/O context on volume id's namespace.
func adminIOContext(t testing.TB, id string) *rados.IOContext {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ioctx.Destroy)
	ioctx.SetNamespace(id)
	return ioctx
}

// deleteWithin calls DeleteVolume of id, each call with a deadline of
// perCall, until it succeeds; each call must answer within its deadline
// (and a second's grace), and Unavailable while the purge goes on. It
// fails the test unless the volume is gone within total.
func deleteWithin(t *testing.T, rt *Runtime, id string, perCall, total time.Duration) (calls int) {
	t.Helper()
	start := time.Now()
	for {
		calls++
		ctx, cancel := context.WithTimeout(t.Context(), perCall)
		began := time.Now()
		_, err := rt.DeleteVolume(ctx, &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
		took := time.Since(began)
		cancel()
		if took > perCall+time.Second {
			t.Fatalf("DeleteVolume call %d took %v, past its %v deadline", calls, took, perCall)
		}
		if err == nil {
			break
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("DeleteVolume call %d: %v, want success or Unavailable", calls, err)
		}
		if time.Since(start) > total {
			t.Fatalf("the volume is not deleted after %d calls in %v: %v", calls, time.Since(start), err)
		}
	}
	if ok, err := rt.cluster.namespaceExists(id); err != nil || ok {
		t.Fatalf("the namespace still exists after DeleteVolume (%v)", err)
	}
	t.Logf("deleted in %d call(s), %v", calls, time.Since(start))
	return calls
}

// tamper is the reviewer's attack: with its attachment's key a tenant
// disables its image's object map and grows it to 10 TiB, so that
// librbd's removal (or shrink) of the image visits every object the size
// allows, a few million, each a round trip. It writes the last object, as
// a tenant using the space would.
func tamper(t *testing.T, rt *Runtime, id string) (att string) {
	t.Helper()
	att, conn := tenant(t, rt, id)
	img, err := rbd.OpenImage(tenantIOContext(t, conn, id), ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	if err := img.UpdateFeatures(rbd.FeatureFastDiff|rbd.FeatureObjectMap, false); err != nil {
		t.Fatalf("the tenant disables the object map: %v", err)
	}
	const huge = 10 << 40
	if err := img.Resize(huge); err != nil {
		t.Fatalf("the tenant grows its image: %v", err)
	}
	if _, err := img.WriteAt([]byte("the end"), huge-4096); err != nil {
		t.Fatalf("the tenant writes past its volume's size: %v", err)
	}
	return att
}

// TestDeleteVolumeOfATamperedImage: a tenant's 10 TiB image without an
// object map is deleted in seconds: the purge removes the objects that
// exist, found by listing the namespace, never every object the size
// allows. librbd's removal took hours, ignoring the call's deadline and
// holding the record's lock.
func TestDeleteVolumeOfATamperedImage(t *testing.T) {
	rt := newRuntime(t)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	giveCell(t, rt, id)
	att := tamper(t, rt, id)
	if err := errors.Join(unpublish(rt, att, id), takeBack(rt, id)); err != nil {
		t.Fatal(err)
	}
	deleteWithin(t, rt, id, 10*time.Second, 30*time.Second)
}

// TestExpandVolumeOfATamperedImage: growing a volume whose image a tenant
// grew past the new size sets the size without librbd's shrink, which
// would visit every object between the sizes.
func TestExpandVolumeOfATamperedImage(t *testing.T) {
	rt := newRuntime(t)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = rt.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
	})
	giveCell(t, rt, id)
	att := tamper(t, rt, id)
	if err := errors.Join(unpublish(rt, att, id), takeBack(rt, id)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	start := time.Now()
	resp, err := rt.ExpandVolume(ctx, &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: 32 << 20})
	if err != nil {
		t.Fatalf("ExpandVolume of the tampered image: %v (after %v)", err, time.Since(start))
	}
	if got := resp.GetVolume().GetSizeBytes(); got != 32<<20 {
		t.Fatalf("ExpandVolume answered size %d, want %d", got, 32<<20)
	}
	img, err := rbd.OpenImageReadOnly(adminIOContext(t, id), ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	if size, err := img.GetSize(); err != nil || size != 32<<20 {
		t.Fatalf("the image is %d bytes (%v), want %d", size, err, 32<<20)
	}
}

// TestDeleteVolumeWithManySnapshots: 200 snapshots took librbd 3m21s to
// remove, a second each, in one call that ignored its deadline. The purge
// removes the snapshot ids a batch at a time, within each call's deadline,
// and a call that runs out of time answers Unavailable; the next goes on.
func TestDeleteVolumeWithManySnapshots(t *testing.T) {
	rt := newRuntime(t)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	giveCell(t, rt, id)
	att, conn := tenant(t, rt, id)
	tio := tenantIOContext(t, conn, id)
	img, err := rbd.OpenImage(tio, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := img.WriteAt([]byte("tenant data"), 0); err != nil {
		t.Fatal(err)
	}
	_ = img.Close()
	if err := errors.Join(unpublish(rt, att, id), takeBack(rt, id)); err != nil {
		t.Fatal(err)
	}
	// What a tenant's snapshots leave, whatever reaped them before: made
	// as the admin after the Unpublish.
	aio := adminIOContext(t, id)
	addSnapshots(t, aio, imageIDOf(t, id), 600)
	if n := snapshotCount(t, aio); n != 600 {
		t.Fatalf("the image has %d snapshots, want 600", n)
	}
	deleteWithin(t, rt, id, 2*time.Second, 60*time.Second)
	expectEmpty(t, aio)
}

// TestADeletingVolumeIsNotRecreatedOrDelegated: a volume whose delete
// is under way answers CreateVolume Unavailable and Delegate
// FailedPrecondition until the delete ends; then CreateVolume makes a new
// volume.
func TestADeletingVolumeIsNotRecreatedOrDelegated(t *testing.T) {
	rt := newRuntime(t)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	aio := adminIOContext(t, id)
	addSnapshots(t, aio, imageIDOf(t, id), 300)
	// A deadline too short for the purge: the volume stays deleting.
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	_, err := rt.DeleteVolume(ctx, &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
	cancel()
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("DeleteVolume with a short deadline = %v, want Unavailable", err)
	}
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); status.Code(err) != codes.Unavailable {
		t.Fatalf("CreateVolume of a deleting volume = %v, want Unavailable", err)
	}
	_, err = rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: id, Delegation: delegationOf(id)})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "only a READY volume") {
		t.Fatalf("Delegate of a deleting volume = %v, want FailedPrecondition", err)
	}
	deleteWithin(t, rt, id, 10*time.Second, 60*time.Second)
	resp, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil))
	if err != nil {
		t.Fatalf("CreateVolume after the delete: %v", err)
	}
	t.Cleanup(func() {
		_, _ = rt.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
	})
	if resp.GetVolume().GetState() != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY {
		t.Fatalf("the recreated volume is %v", resp.GetVolume().GetState())
	}
	if n := snapshotCount(t, adminIOContext(t, id)); n != 0 {
		t.Fatalf("the recreated volume's image has %d snapshots", n)
	}
}

// expectEmpty waits until ioctx's namespace holds no object. An object
// removed while it had clones is still listed until the OSDs trimmed its
// snapshots' clones, in the background and after whatever other snapshots
// await trimming: such a removed object (it no longer stats) counts as
// gone. Whether its snapshots are removed, expectSnapsRemoved checks.
func expectEmpty(t testing.TB, ioctx *rados.IOContext) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var left []string
		if err := ioctx.ListObjects(func(oid string) {
			if _, err := ioctx.Stat(oid); !errors.Is(err, rados.ErrNotFound) {
				left = append(left, oid)
			}
		}); err != nil {
			t.Fatal(err)
		}
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("objects left in the deleted volume's namespace: %v", left)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// expectSnapsRemoved checks that the pool removed the snapshot ids: a read
// of oid at one of them finds nothing, whether or not the OSDs trimmed its
// clone yet. (At a snapshot that still exists, it reads the clone.)
func expectSnapsRemoved(t testing.TB, ioctx *rados.IOContext, oid string, ids []uint64) {
	t.Helper()
	defer func() { _ = ioctx.SetReadSnap(rados.SnapHead) }()
	for _, id := range ids {
		if err := ioctx.SetReadSnap(rados.SnapID(id)); err != nil {
			t.Fatal(err)
		}
		if _, err := ioctx.Read(oid, make([]byte, 16), 0); !errors.Is(err, rados.ErrNotFound) {
			t.Fatalf("a read of %s at snapshot %d = %v, want ENOENT: the snapshot is not removed", oid, id, err)
		}
	}
}

// logBuffer collects a Runtime's log.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// TestPublishLogsATamperedImage: a holder can change its image's size and
// features (its header is writable); the next Publish logs it.
func TestPublishLogsATamperedImage(t *testing.T) {
	var logs logBuffer
	cfg := testConfig(t)
	cfg.Log = slog.New(slog.NewTextHandler(&logs, nil))
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	att := tamper(t, rt, id)
	if strings.Contains(logs.String(), "differs from its record") {
		t.Fatalf("the untampered image's Publish logged a change:\n%s", logs.String())
	}
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(t, rt, publishReq(id, 12, active)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "the image differs from its record") || !strings.Contains(logs.String(), "size=10995116277760") {
		t.Fatalf("the tampered image's Publish logged nothing of it:\n%s", logs.String())
	}
}
