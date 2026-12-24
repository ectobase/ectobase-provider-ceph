// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cephtest

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Image is the image of a test volume, as the provider names it.
const Image = "disk"

// NewVolume creates RBD namespace ns holding an image Image of size bytes,
// both removed when the test ends.
func (c *Cluster) NewVolume(t testing.TB, ns string, size int64) {
	t.Helper()
	conn := c.Admin(t)
	ioctx, err := conn.OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := rbd.NamespaceCreate(ioctx, ns); err != nil {
		ioctx.Destroy()
		t.Fatalf("creating namespace %s: %v", ns, err)
	}
	ioctx.SetNamespace(ns)
	opts := rbd.NewRbdImageOptions()
	defer opts.Destroy()
	// rbdruntime's features (its imageFeatures), all of which krbd maps.
	features := rbd.FeatureLayering | rbd.FeatureExclusiveLock | rbd.FeatureObjectMap | rbd.FeatureFastDiff | rbd.FeatureDeepFlatten
	if err := opts.SetUint64(rbd.ImageOptionFeatures, features); err != nil {
		t.Fatal(err)
	}
	if err := rbd.CreateImage(ioctx, Image, uint64(size), opts); err != nil {
		ioctx.Destroy()
		t.Fatalf("creating %s/%s: %v", ns, Image, err)
	}
	ioctx.Destroy()
	t.Cleanup(func() {
		if err := c.removeVolume(ns); err != nil {
			t.Errorf("removing test volume %s: %v", ns, err)
		}
	})
}

// removeVolume removes ns's image and the namespace, retrying while the
// image still has watchers.
func (c *Cluster) removeVolume(ns string) error {
	conn, err := c.Connect()
	if err != nil {
		return err
	}
	defer conn.Shutdown()
	ioctx, err := conn.OpenIOContext(c.Pool)
	if err != nil {
		return err
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(ns)
	deadline := time.Now().Add(60 * time.Second)
	for {
		err = rbd.RemoveImage(ioctx, Image)
		if err == nil || errors.Is(err, rbd.ErrNotFound) || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil && !errors.Is(err, rbd.ErrNotFound) {
		return err
	}
	ioctx.SetNamespace("")
	if err := rbd.NamespaceRemove(ioctx, ns); err != nil && !errors.Is(err, rbd.ErrNotFound) {
		return err
	}
	return nil
}

// WriteImage writes data at offset 0 of ns's image.
func (c *Cluster) WriteImage(t testing.TB, ns string, data []byte) {
	t.Helper()
	conn := c.Admin(t)
	ioctx, err := conn.OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(ns)
	img, err := rbd.OpenImage(ioctx, Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	if _, err := img.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err := img.Flush(); err != nil {
		t.Fatal(err)
	}
}

// NewUser creates cephx user client.<name> with the caps the provider gives
// an attachment of namespace ns's image (rbdconn.Caps), and returns its key.
// The user is removed when the test ends.
func (c *Cluster) NewUser(t testing.TB, name, ns string) string {
	t.Helper()
	return c.newUser(t, name, ns, false)
}

// NewReadOnlyUser is NewUser with a read-only attachment's caps.
func (c *Cluster) NewReadOnlyUser(t testing.TB, name, ns string) string {
	t.Helper()
	return c.newUser(t, name, ns, true)
}

func (c *Cluster) newUser(t testing.TB, name, ns string, readOnly bool) string {
	t.Helper()
	conn := c.Admin(t)
	mon, osd := rbdconn.Caps(c.Pool, ns, Image, c.ImageID(t, ns), rbdconn.Scope{}, readOnly)
	cmd, err := json.Marshal(map[string]any{
		"prefix": "auth get-or-create",
		"entity": "client." + name,
		"caps":   []string{"mon", mon, "osd", osd},
		"format": "json",
	})
	if err != nil {
		t.Fatal(err)
	}
	out, info, err := conn.MonCommand(cmd)
	if err != nil {
		t.Fatalf("creating client.%s: %v (%s)", name, err, info)
	}
	var users []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 || users[0].Key == "" {
		t.Fatalf("auth get-or-create answered %q: %v", out, err)
	}
	t.Cleanup(func() { _ = c.RemoveUser(name) })
	return users[0].Key
}

// RemoveUser removes cephx user client.<name>; a missing user is fine.
func (c *Cluster) RemoveUser(name string) error {
	conn, err := c.Connect()
	if err != nil {
		return err
	}
	defer conn.Shutdown()
	cmd, _ := json.Marshal(map[string]any{"prefix": "auth rm", "entity": "client." + name})
	_, info, err := conn.MonCommand(cmd)
	if err != nil {
		return fmt.Errorf("auth rm client.%s: %w (%s)", name, err, info)
	}
	return nil
}

// UserExists reports whether cephx user client.<name> exists.
func (c *Cluster) UserExists(t testing.TB, name string) bool {
	t.Helper()
	conn := c.Admin(t)
	cmd, _ := json.Marshal(map[string]any{"prefix": "auth get", "entity": "client." + name, "format": "json"})
	_, _, err := conn.MonCommand(cmd)
	if errors.Is(err, rados.ErrNotFound) {
		return false
	}
	if err != nil {
		t.Fatalf("auth get client.%s: %v", name, err)
	}
	return true
}

// ImageID returns the RBD image id of namespace ns's image.
func (c *Cluster) ImageID(t testing.TB, ns string) string {
	t.Helper()
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(ns)
	img, err := rbd.OpenImageReadOnly(ioctx, Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatalf("opening %s/%s: %v", ns, Image, err)
	}
	defer func() { _ = img.Close() }()
	id, err := img.GetId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
