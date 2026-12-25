// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// The tests in this file act as a tenant: they hold an attachment's key,
// which a compromised host (or root on it, who can read its
// kernel client) has, and attack the provider with it.

// tenant publishes a new attachment of volume id and returns a RADOS
// connection with its key.
func tenant(t *testing.T, rt *Runtime, id string) (att string, conn *rados.Conn) {
	t.Helper()
	att = newAttachmentID()
	resp, err := publish(t, rt, publishReq(att, id, 1, active))
	if err != nil {
		t.Fatal(err)
	}
	c, err := rbdconn.Parse(resp.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	conn, err = cephtest.Shared(t).ConnectWith(string(c.Credential()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	return att, conn
}

// tenantIOContext is an I/O context of conn on the pool in namespace ns.
func tenantIOContext(t *testing.T, conn *rados.Conn, ns string) *rados.IOContext {
	t.Helper()
	ioctx, err := conn.OpenIOContext(cephtest.Shared(t).Pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ioctx.Destroy)
	ioctx.SetNamespace(ns)
	return ioctx
}

func isEPERM(err error) bool { return errno(err) == int(syscall.EPERM) }

// TestTenantCannotReachTheRecord: the volume's record holds its epochs and
// fence watermark. A tenant who could rewrite it would evade Fence; one who
// could hold its lock would make Fence and DeleteVolume Unavailable for
// good. Its key can neither read, write nor lock the record.
func TestTenantCannotReachTheRecord(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	_, conn := tenant(t, rt, id)
	// Its caps hold for this connection: they refuse the record, and not its address.
	img, err := openImage(t, conn, id)
	if err != nil {
		t.Fatalf("the tenant can't open its image: %v", err)
	}
	if err := img.Close(); err != nil {
		t.Fatal(err)
	}
	ns, oid := recordRef(id)
	ioctx := tenantIOContext(t, conn, ns)

	if _, err := ioctx.Read(oid, make([]byte, 4096), 0); !isEPERM(err) {
		t.Fatalf("the tenant's read of the record = %v, want EPERM", err)
	}
	if err := ioctx.WriteFull(oid, []byte(`{"version":1,"phase":"READY"}`)); !isEPERM(err) {
		t.Fatalf("the tenant's write of the record = %v, want EPERM", err)
	}
	ret, err := ioctx.LockExclusive(oid, lockName, "tenant", "tenant", time.Hour, nil)
	if !isEPERM(err) && ret != -int(syscall.EPERM) {
		t.Fatalf("the tenant's lock of the record = %d, %v; want EPERM", ret, err)
	}
	// The provider still fences the volume.
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatalf("Fence after the tenant's attempts: %v", err)
	}
}

// TestTenantKeyReachesOnlyItsImage: an attachment's key opens, reads,
// writes and watches its volume's image, and nothing else: no other image,
// no raw object outside the image's, no RBD directory, no other volume and
// no monitor command that changes the cluster (an OSD blocklist entry, e.g.
// IP:0/0, would cut off every client).
func TestTenantKeyReachesOnlyItsImage(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id, other := newReadyVolume(t, rt), newReadyVolume(t, rt)
	_, conn := tenant(t, rt, id)
	ioctx := tenantIOContext(t, conn, id)

	img, err := rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatalf("the tenant can't open its image: %v", err)
	}
	data := bytes.Repeat([]byte{0x6b}, 64<<10)
	if _, err := img.WriteAt(data, 1<<20); err != nil {
		t.Fatalf("the tenant can't write its image: %v", err)
	}
	got := make([]byte, len(data))
	if _, err := img.ReadAt(got, 1<<20); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("the tenant can't read its image back: %v", err)
	}
	if err := img.Close(); err != nil {
		t.Fatal(err)
	}

	opts := rbd.NewRbdImageOptions()
	defer opts.Destroy()
	if err := rbd.CreateImage(ioctx, "other", 1<<20, opts); !isEPERM(err) {
		t.Fatalf("the tenant's CreateImage = %v, want EPERM", err)
	}
	for _, oid := range []string{"junk", "rbd_directory", "rbd_id.other", "rbd_header.0123456789ab"} {
		if err := ioctx.WriteFull(oid, []byte("x")); !isEPERM(err) {
			t.Fatalf("the tenant's write of the raw object %s = %v, want EPERM", oid, err)
		}
	}
	if _, err := ioctx.Read(recordPrefix+id, make([]byte, 1), 0); !isEPERM(err) {
		t.Fatalf("the tenant's read of an object of another name = %v, want EPERM", err)
	}
	if err := tenantIOContext(t, conn, other).WriteFull("rbd_directory", []byte("x")); !isEPERM(err) {
		t.Fatalf("the tenant's write in another volume = %v, want EPERM", err)
	}
	if _, err := rbd.OpenImage(tenantIOContext(t, conn, other), ImageName, rbd.NoSnapshot); !isEPERM(err) {
		t.Fatalf("the tenant's open of another volume's image = %v, want EPERM", err)
	}
	_, info, err := conn.MonCommand([]byte(`{"prefix":"osd blocklist","blocklistop":"add","addr":"192.0.2.1:0/0"}`))
	if errno(err) != int(syscall.EACCES) {
		t.Fatalf("the tenant's osd blocklist add = %v (%s), want EACCES", err, info)
	}
	_, info, err = conn.MonCommand([]byte(`{"prefix":"auth get-or-create","entity":"client.tenant-made"}`))
	if errno(err) != int(syscall.EACCES) {
		_ = c.RemoveUser("tenant-made")
		t.Fatalf("the tenant's auth get-or-create = %v (%s), want EACCES", err, info)
	}
}

// TestReadOnlyKeyCannotWrite: a read-only publish's key reads its image
// and cannot change it.
func TestReadOnlyKeyCannotWrite(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id, att := newReadyVolume(t, rt), newAttachmentID()
	req := publishReq(att, id, 1, active)
	req.ReadOnly = true
	resp, err := publish(t, rt, req)
	if err != nil {
		t.Fatal(err)
	}
	key, err := rbdconn.Parse(resp.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	conn, err := c.ConnectWith(string(key.Credential()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	ioctx := tenantIOContext(t, conn, id)
	img, err := rbd.OpenImageReadOnly(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatalf("a read-only key can't open its image read-only: %v", err)
	}
	if _, err := img.ReadAt(make([]byte, 4096), 0); err != nil {
		t.Fatalf("a read-only key can't read its image: %v", err)
	}
	_ = img.Close()
	imageID := imageIDOf(t, id)
	if err := ioctx.WriteFull("rbd_data."+imageID+".0000000000000000", []byte("x")); !isEPERM(err) {
		t.Fatalf("a read-only key's write of a data object = %v, want EPERM", err)
	}
}

// imageIDOf is the RBD image id of volume id's image.
func imageIDOf(t testing.TB, id string) string {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(id)
	img, err := rbd.OpenImageReadOnly(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	imageID, err := img.GetId()
	if err != nil {
		t.Fatal(err)
	}
	return imageID
}

// TestDeleteVolumePurgesTheNamespace: whatever the namespace holds, a
// DeleteVolume of a volume nobody holds removes it all. A tenant can still
// make snapshots (no cap refuses them: the mon allows unmanaged-snap ops to
// any write grant on the pool, and the image's header is writable) and data
// objects past the image's end; anything else (another image, one in the
// trash, a raw object) would come from elsewhere, and goes too.
func TestDeleteVolumePurgesTheNamespace(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = rt.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
	})
	att, conn := tenant(t, rt, id)
	ioctx := tenantIOContext(t, conn, id)
	img, err := rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := img.WriteAt(bytes.Repeat([]byte{1}, 4096), 0); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"s1", "s2"} {
		if _, err := img.CreateSnapshot(name); err != nil {
			t.Fatalf("the tenant's snapshot %s: %v", name, err)
		}
		if _, err := img.WriteAt(bytes.Repeat([]byte{2}, 4096), 0); err != nil {
			t.Fatal(err)
		}
	}
	snaps, err := img.GetSnapshotNames()
	if err != nil {
		t.Fatal(err)
	}
	var snapIDs []uint64
	for _, s := range snaps {
		snapIDs = append(snapIDs, s.Id)
	}
	if err := img.Close(); err != nil {
		t.Fatal(err)
	}
	imageID := imageIDOf(t, id)
	if err := ioctx.WriteFull("rbd_data."+imageID+".ffffffffffffffff", []byte("past the end")); err != nil {
		t.Fatalf("the tenant's data object past the image's end: %v", err)
	}
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}

	admin := c.Admin(t)
	aio, err := admin.OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer aio.Destroy()
	aio.SetNamespace(id)
	opts := rbd.NewRbdImageOptions()
	defer opts.Destroy()
	for _, name := range []string{"stray", "trashed"} {
		if err := rbd.CreateImage(aio, name, 1<<20, opts); err != nil {
			t.Fatal(err)
		}
	}
	stray, err := rbd.OpenImage(aio, "stray", rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := stray.CreateSnapshot("protected")
	if err == nil {
		err = snap.Protect()
	}
	_ = stray.Close()
	if err != nil {
		t.Fatal(err)
	}
	trashed := rbd.GetImage(aio, "trashed")
	if err := trashed.Trash(time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := aio.WriteFull("leftover", []byte("x")); err != nil {
		t.Fatal(err)
	}

	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatalf("DeleteVolume of a namespace full of strays: %v", err)
	}
	if ok, err := rt.cluster.namespaceExists(id); err != nil || ok {
		t.Fatalf("the namespace still exists (%v)", err)
	}
	expectEmpty(t, aio)
	// The tenant's writes after its snapshots made clones of the first
	// data object.
	expectSnapsRemoved(t, aio, "rbd_data."+imageID+".0000000000000000", snapIDs)
}

// writer writes one of the image's data objects as a tenant, without
// opening the image: no watch, no lock, nothing but a RADOS session.
type writer struct {
	ioctx *rados.IOContext
	oid   string
}

func newWriter(t *testing.T, conn *rados.Conn, id string) *writer {
	t.Helper()
	w := writerOf(t, conn, id)
	if err := w.write(); err != nil {
		t.Fatalf("the tenant's write before the revocation: %v", err)
	}
	return w
}

// writerOf is newWriter of a client that may not write.
func writerOf(t *testing.T, conn *rados.Conn, id string) *writer {
	t.Helper()
	return &writer{ioctx: tenantIOContext(t, conn, id), oid: "rbd_data." + imageIDOf(t, id) + ".0000000000000000"}
}

func (w *writer) write() error { return w.ioctx.Write(w.oid, []byte("tenant"), 0) }

// expectCutOff checks that the writer's writes fail as those of a blocked client,
// after the moment the OSD needs to learn the blocklist, and keep failing.
func (w *writer) expectCutOff(t *testing.T, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for w.write() == nil {
		if time.Now().After(deadline) {
			t.Fatalf("the tenant still writes 10s after %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range 20 {
		if err := w.write(); errno(err) != int(syscall.ESHUTDOWN) {
			t.Fatalf("the tenant's write %d after %s: %v, want ESHUTDOWN", i, what, err)
		}
	}
}

// TestFenceStopsAWriterWithoutAWatch: deleting a fenced holder's user ends
// none of its sessions. A client that writes without watching the image
// must be cut off all the same: Fence blocklists every monitor session of
// the fenced entity.
func TestFenceStopsAWriterWithoutAWatch(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	_, conn := tenant(t, rt, id)
	w := newWriter(t, conn, id)
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	w.expectCutOff(t, "Fence")
}
