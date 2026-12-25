// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc"

	"github.com/ectobase/ectobase/eri/conformance"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase/pkg/ocidisk/ocidisktest"
)

// TestConformance runs core's ERI VolumeRuntime suite against the real
// server on the test cluster (spec §6), with delegation, whose rows restart the
// provider on the same cluster.
func TestConformance(t *testing.T) { conform(t, true) }

// TestConformanceWithoutDelegation runs it as the provider is by default: it
// does not advertise delegation, and Delegate is Unimplemented.
func TestConformanceWithoutDelegation(t *testing.T) { conform(t, false) }

// restartedConn is a connection to the provider that runs now.
type restartedConn struct{ grpc.ClientConnInterface }

// suiteClients are the clients that the suite connected, by their names.
type suiteClients struct {
	mu sync.Mutex
	in map[string]string // their volumes
}

func (c *suiteClients) connect(t *testing.T, rt *Runtime, credential, id string) string {
	t.Helper()
	name := connectAs(t, rt, credential, id)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.in == nil {
		c.in = map[string]string{}
	}
	c.in[name] = id
	return name
}

// excluded are the clients of volume id that the entries of its obligations cut off.
// An entry of none of them is that of a holder whose clients nobody saw.
func (c *suiteClients) excluded(t *testing.T, rt *Runtime, id string) []string {
	t.Helper()
	listed := blocklisted(t)
	var names []string
	for _, o := range obligationsOf(t, rt, id) {
		entry, ok := strings.CutPrefix(o.Entry, "addr ")
		if !ok || !slices.Contains(listed, entry) {
			t.Fatalf("obligation %+v: want a blocklisted client", o)
		}
		c.mu.Lock()
		for name, vol := range c.in {
			if ip, err := addrIP(name); err == nil && vol == id && clientEntry(ip) == entry {
				names = append(names, name)
			}
		}
		c.mu.Unlock()
	}
	return names
}

func conform(t *testing.T, delegation bool) {
	raw := ocidisktest.Pattern(1<<20, 41)
	src, err := registry.PushDisk(t.Context(), "disks/conformance", raw, "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	other, err := registry.PushDisk(t.Context(), "disks/conformance", raw, "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	oversized, err := registry.Push(t.Context(), ocidisktest.Artifact{
		Repository: "disks/conformance", Tag: "oversized",
		LayerMediaType: ocidisktest.ArtifactType + ".raw", Layer: ocidisktest.Pattern(4096, 42),
		VirtualSize: 2 * conformance.DefaultVolumeSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	// A qcow2 whose backing file is a host path: no acceptable disk.
	backed, err := ocidisktest.QCOW2Backed(t.Context(), "/etc/hostname", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	invalid, err := registry.Push(t.Context(), ocidisktest.Artifact{
		Repository: "disks/conformance", Tag: "backed",
		LayerMediaType: ocidisktest.ArtifactType + ".qcow2", Layer: backed, VirtualSize: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	cfg := testConfig(t)
	cfg.EnableDelegation = delegation
	var rt *Runtime
	// The rows go on, and clean up, with the client they had before a restart.
	conn := &restartedConn{}
	start := func() {
		if rt != nil {
			rt.Close()
		}
		var err error
		if rt, err = New(cfg); err != nil {
			t.Fatal(err)
		}
		conn.ClientConnInterface = eritest.Serve(t, rt.Register)
	}
	start()
	t.Cleanup(func() { rt.Close() })
	clients := &suiteClients{}
	conformance.VolumeRuntime(t, conformance.VolumeRuntimeFixture{
		Dial:             func(*testing.T) grpc.ClientConnInterface { return conn },
		Restart:          func(*testing.T) { start() },
		Source:           ociSourceOf(src.Reference),
		OtherSource:      ociSourceOf(other.Reference),
		OversizedSource:  ociSourceOf(oversized.Reference),
		UnpullableSource: ociSourceOf(registry.Host + "/disks/conformance:missing"),
		InvalidSource:    ociSourceOf(invalid.Reference),
		Eventually:       2 * time.Minute,
		PollInterval:     200 * time.Millisecond,
		// The provider ignores host_addresses: it cuts off each holder by the
		// address of its credential.
		NoAddressFencing: true, ExcludesWithoutAddresses: true,
		HostAddresses: []string{testHostAddr},
		OpenIncident: func(t *testing.T, scope, volumeID string, host *corev1alpha1.HostIncarnation) func() {
			return openIncident(rt)(t, scope, volumeID, host)
		},
		HoldRevocation: func(_ *testing.T, att string) func() {
			// Set from the test, read by the calls it makes after.
			rt.revoking = func(a string) error {
				if a == att {
					return errors.New("held by the test")
				}
				return nil
			}
			return func() { rt.revoking = nil }
		},
		CredentialWorks: func(t *testing.T, att string, credential []byte) bool { return credentialWorks(t, rt, att, credential) },
		Release: &conformance.ReleaseFixture{
			Sign: func(t *testing.T, cellUID string, st *corev1alpha1.ReleaseStatement) *corev1alpha1.SignedStatement {
				signed, err := cellCAs.sign(cellUID, st)
				if err != nil {
					t.Fatal(err)
				}
				return signed
			},
			Connect: func(t *testing.T, req *volumeruntimev1alpha1.AuthorizeHostRequest, credential []byte) string {
				return clients.connect(t, rt, string(credential), req.GetVolumeId())
			},
			ExcludesCredentials: true,
			Exclusions:          func(t *testing.T, volumeID string) []string { return clients.excluded(t, rt, volumeID) },
			// A Fence records the epoch only once the exclusion is in effect, so
			// here it stops before both (TestNobodyWritesBesideAnUnfinishedFence
			// has the other steps).
			HoldExclusion: func(*testing.T, string) func() {
				return faults.Set("rbdruntime.entries.recorded", func() error { return errors.New("held by the test") })
			},
			HoldPromotion: func(*testing.T, string) func() {
				return faults.Set("rbdruntime.grant.given", func() error { return errors.New("held by the test") })
			},
		},
	})

	// Every row cleaned up after itself: no volume namespace is left.
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	if names, err := rbd.NamespaceList(ioctx); err != nil || len(names) != 0 {
		t.Fatalf("namespaces left after the suite: %v (%v)", names, err)
	}
}
