// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
)

// registry is the package's OCI registry, next to the cephtest cluster.
var registry *ocitest.Registry

func TestMain(m *testing.M) {
	// The stand-in provider of TestQemuImgDiesWithTheProvider needs no
	// cluster.
	if script := os.Getenv(qemuImgHelperEnv); script != "" {
		qemuImgHelperMain(script)
	}
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	reg, err := ocitest.Start(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer reg.Close()
	registry = reg
	return cephtest.Run(m)
}

// testConfig is a Config for the test cluster and registry.
func testConfig(t testing.TB) Config {
	c := cephtest.Shared(t)
	return Config{
		ConfPath:            c.ConfPath,
		KeyringPath:         c.KeyringPath,
		User:                "admin",
		Pool:                c.Pool,
		StateDir:            t.TempDir(),
		PlainHTTPRegistries: []string{registry.Host},
		// A failed attempt's successor may start at once.
		ImportRetryBackoff: 100 * time.Millisecond,
		// The fence obligations are audited only when a test asks: an
		// audit reinstalls every test's entries.
		FenceAuditInterval: -1,
		CellCA:             cellCAs.roots,
		ClientRange:        testClients,
		Log:                slog.New(slog.DiscardHandler),
	}
}

// testStore is a cluster connection and a record store on it.
func testStore(t testing.TB) (*cluster, *store) {
	t.Helper()
	cfg := testConfig(t)
	if err := cfg.complete(); err != nil {
		t.Fatal(err)
	}
	c, err := dialCluster(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c, &store{c: c, timeout: cfg.LockTimeout}
}

// newVolumeID returns a volume id no other test uses.
func newVolumeID(t testing.TB) string { return "vol-" + randHex(6) }

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// dropVolume removes volume id's record, image and namespace.
func dropVolume(t testing.TB, c *cluster, s *store, id string) {
	t.Helper()
	err := s.withLock(context.Background(), id, func(l *locked) error {
		if err := removeImage(l.ioctx); err != nil {
			return err
		}
		return l.drop()
	})
	if err != nil && err != errNoVolume {
		t.Errorf("dropping volume %s: %v", id, err)
	}
	if err := c.removeNamespace(id); err != nil {
		t.Errorf("removing namespace %s: %v", id, err)
	}
}

// testClients is where the addresses of the tests' clients are from: loopback
// addresses, which a client of a test can have (cephtest.Cluster.ConnectWith).
var testClients = netip.MustParsePrefix("127.64.0.0/10")
