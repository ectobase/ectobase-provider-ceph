// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

func TestMain(m *testing.M) { os.Exit(cephtest.Run(m)) }

// TestServeRuntime: the in-process runtime passes the volumeprovider's own
// endpoint check over the socket, advertising ceph-rbd and oci-disk, so the
// pool gets the oci-disk capability. The socket is 0600 whatever the umask.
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
	old := syscall.Umask(0)
	sock := filepath.Join(dir, "run", "rt.sock")
	conn, stop, err := serveRuntime(rt, "unix://"+sock)
	syscall.Umask(old)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if fi, err := os.Stat(sock); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the runtime socket: %v, %v; want mode 0600", fi.Mode(), err)
	}

	// The chart's exec probes: probe, the command.
	if code := run([]string{"probe", "--endpoint=unix://" + sock}); code != 0 {
		t.Fatalf("probe: exit %d, want 0", code)
	}
	info, err := volumeprovider.CheckEndpoint(t.Context(), conn)
	if err != nil {
		t.Fatalf("the volumeprovider's endpoint check failed: %v", err)
	}
	if !slices.Equal(info.Drivers, []string{"ceph-rbd"}) || !slices.Equal(info.Sources, []string{volumeprovider.SourceOCIDisk}) {
		t.Fatalf("endpoint info %+v, want drivers [ceph-rbd] and sources [oci-disk]", info)
	}
	if got := volumeprovider.PoolCapabilities(info.Sources); !slices.Equal(got, []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}) {
		t.Fatalf("pool capabilities %v", got)
	}
}
