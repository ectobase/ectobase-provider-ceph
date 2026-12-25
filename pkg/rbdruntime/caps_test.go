// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ceph/go-ceph/rbd"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
)

// providerCaps are the caps the README and docs/operations.md give the
// provider's cephx user, for pool.
func providerCaps(pool string) []string {
	return []string{
		"mon", "allow *",
		"osd", "profile rbd pool=" + pool,
		"mgr", "profile rbd pool=" + pool,
	}
}

// TestTheDocumentedProviderCapsSuffice runs the provider as a user with
// the documented caps, not client.admin: an import through qemu-img (its
// own user), Publish, Fence (sessions, blocklist, lock, a lost host's
// range and the monitors' addresses), Unpublish, and a
// DeleteVolume that purges a snapshot.
func TestTheDocumentedProviderCapsSuffice(t *testing.T) {
	c := cephtest.Shared(t)
	const user = "ectobase-provider-test"
	cmd, err := json.Marshal(map[string]any{"prefix": "auth get-or-create", "entity": "client." + user, "caps": providerCaps(c.Pool), "format": "json"})
	if err != nil {
		t.Fatal(err)
	}
	out, info, err := c.Admin(t).MonCommand(cmd)
	if err != nil {
		t.Fatalf("creating the provider's user: %v (%s)", err, info)
	}
	t.Cleanup(func() { _ = c.RemoveUser(user) })
	var users []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 {
		t.Fatalf("auth get-or-create answered %v", err)
	}
	keyring := filepath.Join(t.TempDir(), "keyring")
	if err := os.WriteFile(keyring, fmt.Appendf(nil, "[client.%s]\n\tkey = %s\n", user, users[0].Key), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.User, cfg.KeyringPath = user, keyring
	rt := newRuntimeWith(t, cfg)
	if !probe(t, rt) {
		t.Fatal("the provider's Probe is not ready")
	}

	f, err := registry.PushDisk(t.Context(), "disks/caps", ocitest.Pattern(1<<20, 72), "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	id := newVolumeID(t)
	if info := importOutcome(t, rt, id, 16<<20, f.Reference); info.GetState() != ready {
		t.Fatalf("the import ended %v %q", info.GetState(), info.GetMessage())
	}
	att, conn := tenant(t, rt, id)
	img, err := rbd.OpenImage(tenantIOContext(t, conn, id), ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := img.WriteAt(make([]byte, 4096), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := img.CreateSnapshot("s1"); err != nil {
		t.Fatal(err)
	}
	releaseLater(t, rt, id)
	fence(t, rt, id, "HostLost")
	_ = img.Close()
	if err := unpublish(rt, att, id); err != nil {
		t.Fatalf("Unpublish: %v", err)
	}
	// The Fence kept the user, and the deletion finds it.
	if len(usersOf(t, att)) != 1 {
		t.Fatal("no user is left for the deletion to find")
	}
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
	if left := usersOf(t, att); len(left) != 0 {
		t.Fatalf("the deletion left %v", left)
	}
}
