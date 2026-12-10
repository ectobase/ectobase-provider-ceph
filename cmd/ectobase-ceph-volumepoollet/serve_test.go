// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/volumepoollet"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

func TestMain(m *testing.M) { os.Exit(cephtest.Run(m)) }

// TestServeRuntime: the in-process runtime passes the volumepoollet's own
// endpoint check over the socket, advertising ceph-rbd and oci-disk, so the
// pool gets the oci-disk capability.
func TestServeRuntime(t *testing.T) {
	c := cephtest.Shared(t)
	rt, err := rbdruntime.New(rbdruntime.Config{
		ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool,
		StateDir: t.TempDir(), Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	dir, err := os.MkdirTemp("/tmp", "vpl-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	conn, stop, err := serveRuntime(rt, "unix://"+filepath.Join(dir, "run", "rt.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	info, err := volumepoollet.CheckEndpoint(t.Context(), conn)
	if err != nil {
		t.Fatalf("the volumepoollet's endpoint check failed: %v", err)
	}
	if !slices.Equal(info.Drivers, []string{"ceph-rbd"}) || !slices.Equal(info.Sources, []string{volumepoollet.SourceOCIDisk}) {
		t.Fatalf("endpoint info %+v, want drivers [ceph-rbd] and sources [oci-disk]", info)
	}
	if got := volumepoollet.PoolCapabilities(info.Sources); !slices.Equal(got, []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}) {
		t.Fatalf("pool capabilities %v", got)
	}
}
