// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase/pkg/ocidisk/ocidisktest"
)

const (
	provisioning = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING
	ready        = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY
	failed       = volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED
)

func newRuntime(t testing.TB) *Runtime { return newRuntimeWith(t, testConfig(t)) }

func newRuntimeWith(t testing.TB, cfg Config) *Runtime {
	t.Helper()
	rt, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	return rt
}

func createReq(id string, size int64, src *volumeruntimev1alpha1.VolumeSource) *volumeruntimev1alpha1.CreateVolumeRequest {
	return &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: id, SizeBytes: size, Source: src}
}

func ociSourceOf(reference string) *volumeruntimev1alpha1.VolumeSource {
	return &volumeruntimev1alpha1.VolumeSource{Kind: &volumeruntimev1alpha1.VolumeSource_Oci{
		Oci: &volumeruntimev1alpha1.OCIImage{Reference: reference},
	}}
}

// deleteLater deletes volume id when the test ends (before rt closes:
// cleanups run last-registered first).
func deleteLater(t testing.TB, rt *Runtime, id string) {
	t.Cleanup(func() {
		if _, err := rt.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Errorf("deleting volume %s: %v", id, err)
		}
	})
}

// settle repeats req until its volume leaves PROVISIONING.
func settle(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.CreateVolumeRequest) *volumeruntimev1alpha1.VolumeInfo {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		resp, err := rt.CreateVolume(context.Background(), req)
		if err != nil {
			t.Fatalf("CreateVolume while settling: %v", err)
		}
		if resp.GetVolume().GetState() != provisioning {
			return resp.GetVolume()
		}
		if time.Now().After(deadline) {
			t.Fatalf("volume %s still PROVISIONING after 90s: %q", req.GetVolumeId(), resp.GetVolume().GetMessage())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitHeld waits until a blob download waits at the registry's gate.
func waitHeld(t testing.TB) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for registry.HeldRequests() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no blob download reached the registry's gate")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// holdBlobs holds the registry's blob downloads until the test ends or
// registry.ReleaseBlobs.
func holdBlobs(t testing.TB) {
	registry.HoldBlobs()
	t.Cleanup(registry.ReleaseBlobs)
}

// readImage reads n bytes from the start of volume id's image, as admin.
func readImage(t testing.TB, id string, n int) []byte {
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
		t.Fatalf("opening volume %s's image: %v", id, err)
	}
	defer func() { _ = img.Close() }()
	b := make([]byte, n)
	if _, err := img.ReadAt(b, 0); err != nil {
		t.Fatalf("reading volume %s's image: %v", id, err)
	}
	return b
}

func imageSize(t testing.TB, id string) int64 {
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
	size, err := img.GetSize()
	if err != nil {
		t.Fatal(err)
	}
	return int64(size)
}

func isZero(b []byte) bool { return bytes.Count(b, []byte{0}) == len(b) }

func expectCode(t testing.TB, err error, want codes.Code, what string) {
	t.Helper()
	if status.Code(err) != want {
		t.Fatalf("%s: %v, want code %v", what, err, want)
	}
}

func expectReason(t testing.TB, err error, want, what string) {
	t.Helper()
	if got := eristatus.Reason(err); got != want {
		t.Fatalf("%s: %v (reason %q), want reason %s", what, err, got, want)
	}
}

func TestCreateVolumeWithoutSource(t *testing.T) {
	rt := newRuntime(t)
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	req := createReq(id, 64<<20, nil)
	first, err := rt.CreateVolume(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	want := &volumeruntimev1alpha1.VolumeInfo{VolumeId: id, SizeBytes: 64 << 20, State: ready}
	if !proto.Equal(first.GetVolume(), want) {
		t.Fatalf("CreateVolume = %v, want %v", first.GetVolume(), want)
	}
	second, err := rt.CreateVolume(t.Context(), req)
	if err != nil || !proto.Equal(first, second) {
		t.Fatalf("repeated CreateVolume = %v, %v; want %v", second, err, first)
	}
	if got := imageSize(t, id); got != 64<<20 {
		t.Fatalf("the image is %d bytes, want %d", got, 64<<20)
	}
	_, err = rt.CreateVolume(t.Context(), createReq(id, 128<<20, nil))
	expectReason(t, err, eristatus.ReasonConflict, "CreateVolume with another size")
	_, err = rt.CreateVolume(t.Context(), createReq(id, 64<<20, ociSourceOf(registry.Host+"/disks/none:1")))
	expectReason(t, err, eristatus.ReasonConflict, "CreateVolume adding a source")
}

func TestCreateVolumeRejects(t *testing.T) {
	rt := newRuntime(t)
	id := newVolumeID(t)
	_, err := rt.CreateVolume(t.Context(), createReq("a/b", 1<<20, nil))
	expectCode(t, err, codes.InvalidArgument, "CreateVolume with an invalid id")
	_, err = rt.CreateVolume(t.Context(), createReq(id, 0, nil))
	expectCode(t, err, codes.InvalidArgument, "CreateVolume of size 0")
	enc := createReq(id, 1<<20, nil)
	enc.Encryption = &corev1alpha1.AtRestKey{KmsClass: "k", KeyId: "k"}
	_, err = rt.CreateVolume(t.Context(), enc)
	expectReason(t, err, eristatus.ReasonUnsupported, "CreateVolume with encryption")
	_, err = rt.CreateVolume(t.Context(), createReq(id, 1<<20, &volumeruntimev1alpha1.VolumeSource{}))
	expectReason(t, err, eristatus.ReasonUnsupported, "CreateVolume with a source of no known kind")
	_, err = rt.CreateVolume(t.Context(), createReq(id, 1<<20, ociSourceOf("")))
	expectCode(t, err, codes.InvalidArgument, "CreateVolume with an OCI source without a reference")
	if ok, err := rt.cluster.namespaceExists(id); err != nil || ok {
		t.Fatalf("a refused CreateVolume left namespace %s (%v)", id, err)
	}
}

func TestCreateVolumeImports(t *testing.T) {
	raw := ocidisktest.Pattern(3<<20+512, 21)
	for _, format := range []string{"raw", "qcow2"} {
		t.Run(format, func(t *testing.T) {
			f, err := registry.PushDisk(t.Context(), "disks/create", raw, format, "")
			if err != nil {
				t.Fatal(err)
			}
			rt := newRuntime(t)
			id := newVolumeID(t)
			deleteLater(t, rt, id)
			req := createReq(id, 16<<20, ociSourceOf(f.Reference))
			first, err := rt.CreateVolume(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			if first.GetVolume().GetState() != provisioning {
				t.Fatalf("the first CreateVolume with a source answered %v, want PROVISIONING", first.GetVolume().GetState())
			}
			info := settle(t, rt, req)
			if info.GetState() != ready || info.GetMessage() != "" || info.GetReason() != "" {
				t.Fatalf("the import ended %v %q %q, want READY", info.GetState(), info.GetMessage(), info.GetReason())
			}
			got := readImage(t, id, 16<<20)
			if !bytes.Equal(got[:len(raw)], raw) {
				t.Fatal("the image does not start with the disk")
			}
			if !isZero(got[len(raw):]) {
				t.Fatal("the image past the disk is not zero")
			}
			if rt.imports.active(id) {
				t.Fatal("the import still runs after READY")
			}
		})
	}
}

func TestExpandVolume(t *testing.T) {
	rt := newRuntime(t)
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 64<<20, nil)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		resp, err := rt.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: 128 << 20})
		if err != nil || resp.GetVolume().GetSizeBytes() != 128<<20 {
			t.Fatalf("ExpandVolume (idempotent) = %v, %v", resp, err)
		}
	}
	if got := imageSize(t, id); got != 128<<20 {
		t.Fatalf("the image is %d bytes, want %d", got, 128<<20)
	}
	_, err := rt.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: 64 << 20})
	expectCode(t, err, codes.InvalidArgument, "shrinking a volume")
	_, err = rt.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: newVolumeID(t), SizeBytes: 64 << 20})
	expectCode(t, err, codes.NotFound, "ExpandVolume of an unknown volume")
	// The size identity is the first create's size.
	resp, err := rt.CreateVolume(t.Context(), createReq(id, 64<<20, nil))
	if err != nil || resp.GetVolume().GetSizeBytes() != 128<<20 {
		t.Fatalf("CreateVolume with the first size after an expand = %v, %v; want the grown volume", resp, err)
	}
}

// TestExpandVolumeOfAHolder: the record says whether a volume may grow, whatever the image's
// lock and watchers say. Nobody has the image open here, so librbd would grow it each time.
func TestExpandVolumeOfAHolder(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	size := int64(16 << 20)
	grow := func(to int64) error {
		_, err := rt.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: to})
		return err
	}
	grows := func(when string) {
		t.Helper()
		size += 16 << 20
		if err := grow(size); err != nil {
			t.Fatalf("ExpandVolume %s: %v", when, err)
		}
	}
	refused := func(when string) {
		t.Helper()
		expectReason(t, grow(size+16<<20), eristatus.ReasonConflict, "ExpandVolume "+when)
		if err := grow(size); err != nil {
			t.Fatalf("ExpandVolume to the size it has, %s: %v", when, err)
		}
		if got := imageSize(t, id); got != size {
			t.Fatalf("the image is %d bytes %s, want %d", got, when, size)
		}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	grows("while delegated to a cell, without a holder")
	reader := publishReq(id, 11, active)
	reader.ReadOnly = true
	_, err := publish(t, rt, reader)
	must(err)
	grows("beside a reader")
	must(unpublish(rt, attachmentOf(id, 11), id))
	_, err = publish(t, rt, publishReq(id, 12, active))
	must(err)
	refused("while a holder may write")
	_, err = publish(t, rt, publishReq(id, 13, target))
	must(err)
	refused("during a migration")
	must(unpublish(rt, attachmentOf(id, 12), id))
	_, err = rt.Promote(t.Context(), promoteReq(id, 13))
	must(err)
	refused("after the Promote of a migration target")
	_, err = rt.Fence(t.Context(), fenceReq(id, 13, "Manual"))
	must(err)
	grows("once its holder is cut off")
}

func TestExpandVolumeDuringAnImport(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/expand", ocidisktest.Pattern(1<<20, 22), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	rt := newRuntime(t)
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	holdBlobs(t)
	req := createReq(id, 16<<20, ociSourceOf(f.Reference))
	if _, err := rt.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	waitHeld(t)
	_, err = rt.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: 32 << 20})
	expectCode(t, err, codes.FailedPrecondition, "ExpandVolume of a PROVISIONING volume")
	registry.ReleaseBlobs()
	if info := settle(t, rt, req); info.GetState() != ready {
		t.Fatalf("the import ended %v %q", info.GetState(), info.GetMessage())
	}
}

func TestDeleteVolume(t *testing.T) {
	rt := newRuntime(t)
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: newVolumeID(t)}); err != nil {
		t.Fatalf("DeleteVolume of an unknown volume: %v", err)
	}

	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	// A client with the image open read-write is a watcher: IN_USE.
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(id)
	img, err := rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	_, err = rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
	expectReason(t, err, eristatus.ReasonInUse, "DeleteVolume of an open volume")
	if err := img.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatalf("DeleteVolume (idempotent): %v", err)
		}
	}
	if ok, err := rt.cluster.namespaceExists(id); err != nil || ok {
		t.Fatalf("namespace %s still exists after DeleteVolume (%v)", id, err)
	}
}

func TestDeleteVolumeDuringAnImport(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/delete", ocidisktest.Pattern(1<<20, 23), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	rt := newRuntime(t)
	id := newVolumeID(t)
	holdBlobs(t)
	req := createReq(id, 16<<20, ociSourceOf(f.Reference))
	if _, err := rt.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	waitHeld(t)
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatalf("DeleteVolume of a PROVISIONING volume: %v", err)
	}
	if rt.imports.active(id) {
		t.Fatal("the import still runs after DeleteVolume")
	}
	registry.ReleaseBlobs()

	deleteLater(t, rt, id)
	again := createReq(id, 32<<20, ociSourceOf(f.Reference))
	resp, err := rt.CreateVolume(t.Context(), again)
	if err != nil || resp.GetVolume().GetState() != provisioning {
		t.Fatalf("CreateVolume of the deleted id with another size = %v, %v; want a new PROVISIONING volume", resp, err)
	}
	if info := settle(t, rt, again); info.GetState() != ready {
		t.Fatalf("the new import ended %v %q", info.GetState(), info.GetMessage())
	}
}
