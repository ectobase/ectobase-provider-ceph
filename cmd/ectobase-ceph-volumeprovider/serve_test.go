// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

func TestMain(m *testing.M) {
	log := logr.FromSlogHandler(forbidden)
	ctrl.SetLogger(log)
	klog.SetLogger(log)
	os.Exit(cephtest.Run(m))
}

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

// TestStartNeedsTheCertificate: a provider without its certificate for the cells ends at
// its start.
func TestStartNeedsTheCertificate(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--cell-certificate-dir="+t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if code := start(t.Context(), c); code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
}

// started is a provider that runs (start) while central cannot be reached.
type started struct {
	cfg      *config
	endpoint string
	ended    chan int
	stop     context.CancelFunc
}

// startWithoutCentral starts a provider of c's pool with the files conf and keyring.
func startWithoutCentral(t *testing.T, c *cephtest.Cluster, conf, keyring string) *started {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "vpl-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	file := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	// Nothing listens on port 1.
	kubeconfig := file("kubeconfig", `{apiVersion: v1, kind: Config, current-context: a, clusters: [{name: a, cluster: {server: "https://127.0.0.1:1"}}], contexts: [{name: a, context: {cluster: a, user: a}}], users: [{name: a, user: {}}]}`)
	content, err := providercell.Encode([]providercell.Cell{{Name: "cell-a", UID: "cell-a-uid", Server: "https://127.0.0.1:1", CABundle: eritest.NewCell(t).CA(), HostRanges: []netip.Prefix{netip.MustParsePrefix("198.18.0.0/24")}}})
	if err != nil {
		t.Fatal(err)
	}
	file(providercell.KnownCellsKey, content)
	endpoint := "unix://" + filepath.Join(dir, "rt.sock")
	args := []string{"--kubeconfig=" + kubeconfig, "--pool=vpool-a", "--provisioner=p", "--capacity=1Ti", "--ceph-conf=" + conf, "--ceph-keyring=" + keyring,
		"--ceph-pool=" + c.Pool, "--state-dir=" + t.TempDir(), "--runtime-endpoint=" + endpoint}

	eritest.NewCell(t).IssuePlugin(t, "any", dir) // no cell answers that would ask whose it is
	with, err := parseFlags(append(args, "--cell-certificate-dir="+dir, "--known-cells="+dir, "--known-cells-configmap=ns/known"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	p := &started{cfg: with, endpoint: endpoint, ended: make(chan int, 1), stop: stop}
	go func() { p.ended <- start(ctx, with) }()
	return p
}

// runs fails the test if the provider has ended.
func (p *started) runs(t *testing.T) {
	t.Helper()
	select {
	case code := <-p.ended:
		t.Fatalf("the provider ended with exit %d", code)
	default:
	}
}

// probes is whether the chart's probe with args succeeds.
func (p *started) probes(args ...string) bool {
	return run(append([]string{"probe", "--endpoint=" + p.endpoint}, args...)) == 0
}

// within waits until ok, at most for limit, while the provider runs.
func (p *started) within(t *testing.T, limit time.Duration, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(limit); !ok(); time.Sleep(100 * time.Millisecond) {
		p.runs(t)
		if time.Now().After(deadline) {
			t.Fatalf("not %s within %v", what, limit)
		}
	}
}

// ends stops the provider, which ends well.
func (p *started) ends(t *testing.T) {
	t.Helper()
	p.stop()
	if code := <-p.ended; code != 0 {
		t.Fatalf("exit %d at its end, want 0", code)
	}
}

// TestStartWithoutCentral: the provider serves while central cannot be reached.
func TestStartWithoutCentral(t *testing.T) {
	c := cephtest.Shared(t)
	p := startWithoutCentral(t, c, c.ConfPath, c.KeyringPath)
	p.within(t, time.Minute, "ready", func() bool { return p.probes() })
	// It goes on: the check of central failed once by now, or fails now.
	if _, err := registeredPool(t.Context(), p.cfg.options.Config, "vpool-a"); err == nil {
		t.Fatal("central answered")
	}
	p.runs(t)
	p.ends(t)
}
