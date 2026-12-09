// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cephtest_test

import (
	"bytes"
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

func TestMain(m *testing.M) { os.Exit(cephtest.Run(m)) }

// TestCreateAndRemoveImage is the spec §6 smoke test: go-ceph creates,
// writes, reads and removes an RBD image on the test cluster.
func TestCreateAndRemoveImage(t *testing.T) {
	c := cephtest.Shared(t)
	if c.FSID == "" || c.MonHost == "" {
		t.Fatalf("cluster without FSID or MonHost: %+v", c)
	}
	conn := c.Admin(t)
	ioctx, err := conn.OpenIOContext(c.Pool)
	if err != nil {
		t.Fatalf("opening pool %s: %v", c.Pool, err)
	}
	defer ioctx.Destroy()

	opts := rbd.NewRbdImageOptions()
	defer opts.Destroy()
	if err := opts.SetUint64(rbd.ImageOptionFeatures, rbd.FeatureLayering|rbd.FeatureExclusiveLock); err != nil {
		t.Fatal(err)
	}
	if err := rbd.CreateImage(ioctx, "smoke", 64<<20, opts); err != nil {
		t.Fatalf("CreateImage: %v", err)
	}
	img, err := rbd.OpenImage(ioctx, "smoke", rbd.NoSnapshot)
	if err != nil {
		t.Fatalf("OpenImage: %v", err)
	}
	data := bytes.Repeat([]byte("ectobase"), 512)
	if _, err := img.WriteAt(data, 1<<20); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	got := make([]byte, len(data))
	if _, err := img.ReadAt(got, 1<<20); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if err := img.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("read back other bytes than written")
	}

	if err := rbd.RemoveImage(ioctx, "smoke"); err != nil {
		t.Fatalf("RemoveImage: %v", err)
	}
	names, err := rbd.GetImageNames(ioctx)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(names, "smoke") {
		t.Fatalf("image smoke still listed: %v", names)
	}
}

// TestVolumesAndUsers checks the helpers the VolumeNode tests use: a user
// made by NewUser opens the image of its own namespace only.
func TestVolumesAndUsers(t *testing.T) {
	c := cephtest.Shared(t)
	c.NewVolume(t, "cephtest-a", 16<<20)
	c.NewVolume(t, "cephtest-b", 16<<20)
	want := bytes.Repeat([]byte{0xab}, 4096)
	c.WriteImage(t, "cephtest-a", want)

	key := c.NewUser(t, "ecto-cephtest", "cephtest-a")
	conn, err := c.ConnectAs("ecto-cephtest", key)
	if err != nil {
		t.Fatalf("connecting as client.ecto-cephtest: %v", err)
	}
	defer conn.Shutdown()
	ioctx, err := conn.OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()

	ioctx.SetNamespace("cephtest-a")
	img, err := rbd.OpenImageReadOnly(ioctx, cephtest.Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatalf("the user can't open the image of its namespace: %v", err)
	}
	got := make([]byte, len(want))
	_, err = img.ReadAt(got, 0)
	_ = img.Close()
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("reading its namespace's image: %v", err)
	}

	ioctx.SetNamespace("cephtest-b")
	if img, err := rbd.OpenImageReadOnly(ioctx, cephtest.Image, rbd.NoSnapshot); err == nil {
		_ = img.Close()
		t.Fatal("the user opened the image of another namespace")
	} else if errors.Is(err, rbd.ErrNotFound) {
		t.Fatalf("the other namespace's image looks missing, not forbidden: %v", err)
	}
}
