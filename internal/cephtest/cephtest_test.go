// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cephtest_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

// abandonEnv makes the test binary a test process that starts a cluster,
// writes its container's name and directory to the file the variable
// names, and waits to be killed.
const abandonEnv = "ECTOBASE_CEPHTEST_ABANDON"

func TestMain(m *testing.M) {
	if out := os.Getenv(abandonEnv); out != "" {
		c, err := cephtest.Start(context.Background())
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		if err := os.WriteFile(out+".tmp", []byte(c.Container()+"\n"+c.Dir), 0o600); err != nil || os.Rename(out+".tmp", out) != nil {
			os.Exit(2)
		}
		select {}
	}
	os.Exit(cephtest.Run(m))
}

// TestCreateAndRemoveImage is the spec §6 smoke test: go-ceph creates,
// writes, reads and removes an RBD image on the test cluster.
func TestCreateAndRemoveImage(t *testing.T) {
	c := cephtest.Shared(t)
	if c.FSID == "" || c.MonHost == "" {
		t.Fatalf("cluster without FSID or MonHost: fsid %q, mon_host %q", c.FSID, c.MonHost)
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

// TestVolumesAndUsers checks the helpers the VolumePlugin tests use: a user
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

// TestAnAbandonedClusterIsRemoved: a test process that dies without its
// deferred Stop (a test timeout panics; here SIGKILL) leaves no container
// and no directory: its watcher removes them.
func TestAnAbandonedClusterIsRemoved(t *testing.T) {
	out := filepath.Join(t.TempDir(), "cluster")
	child := exec.Command(os.Args[0], "-test.run=^$")
	child.Env = append(os.Environ(), abandonEnv+"="+out)
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = child.Process.Kill(); _ = child.Wait() })
	var b []byte
	deadline := time.Now().Add(3 * time.Minute)
	for {
		var err error
		if b, err = os.ReadFile(out); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the abandoned test process started no cluster")
		}
		time.Sleep(100 * time.Millisecond)
	}
	container, dir, _ := strings.Cut(string(b), "\n")
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	deadline = time.Now().Add(60 * time.Second)
	for {
		_, statErr := os.Stat(dir)
		if exec.Command("docker", "inspect", container).Run() != nil && errors.Is(statErr, os.ErrNotExist) {
			return
		}
		if time.Now().After(deadline) {
			_ = exec.Command("docker", "rm", "-f", "-v", container).Run()
			t.Fatalf("the killed test process's container %s or directory %s outlived it", container, dir)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// TestReapOrphans: a container and a directory whose test process is gone
// (and whose watcher too) are removed by the next cluster's start; those of
// a live process are not.
func TestReapOrphans(t *testing.T) {
	dead := exec.Command("true")
	if err := dead.Run(); err != nil {
		t.Fatal(err)
	}
	image := os.Getenv(cephtest.ImageEnv)
	if image == "" {
		image = cephtest.DefaultImage
	}
	orphan := fmt.Sprintf("ectobase-cephtest-%d-1", dead.Process.Pid)
	if out, err := exec.Command("docker", "create", "--name", orphan, image).CombinedOutput(); err != nil {
		t.Fatalf("docker create: %v: %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", orphan).Run() })
	orphanDir := filepath.Join(os.TempDir(), fmt.Sprintf("cephtest-%d-x", dead.Process.Pid))
	if err := os.Mkdir(orphanDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(orphanDir) })
	cephtest.ReapOrphans()
	if exec.Command("docker", "inspect", orphan).Run() == nil {
		t.Fatalf("the orphaned container %s is still there", orphan)
	}
	if _, err := os.Stat(orphanDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the orphaned directory %s is still there (%v)", orphanDir, err)
	}
	if exec.Command("docker", "inspect", cephtest.Shared(t).Container()).Run() != nil {
		t.Fatal("ReapOrphans removed the live test process's cluster")
	}
}

// TestReadOnlyUser: a user made by NewReadOnlyUser reads its namespace's
// image and cannot write it.
func TestReadOnlyUser(t *testing.T) {
	c := cephtest.Shared(t)
	c.NewVolume(t, "cephtest-ro", 16<<20)
	want := bytes.Repeat([]byte{0xcd}, 4096)
	c.WriteImage(t, "cephtest-ro", want)
	key := c.NewReadOnlyUser(t, "ecto-cephtest-ro", "cephtest-ro")
	conn, err := c.ConnectAs("ecto-cephtest-ro", key)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Shutdown()
	ioctx, err := conn.OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace("cephtest-ro")
	img, err := rbd.OpenImageReadOnly(ioctx, cephtest.Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatalf("opening read-only: %v", err)
	}
	got := make([]byte, len(want))
	_, err = img.ReadAt(got, 0)
	_ = img.Close()
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("reading: %v", err)
	}
	if err := ioctx.WriteFull("rbd_data."+c.ImageID(t, "cephtest-ro")+".0000000000000000", want); err == nil {
		t.Fatal("a read-only user wrote a data object")
	}
}
