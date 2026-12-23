// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase/eri/conformance"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
)

// TestConformance runs core's ERI VolumeRuntime suite against the real
// server on the test cluster (spec §6).
func TestConformance(t *testing.T) {
	raw := ocitest.Pattern(1<<20, 41)
	src, err := registry.PushDisk(t.Context(), "disks/conformance", raw, "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	other, err := registry.PushDisk(t.Context(), "disks/conformance", raw, "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	oversized, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/conformance", Tag: "oversized",
		LayerMediaType: ocitest.ArtifactType + ".raw", Layer: ocitest.Pattern(4096, 42),
		VirtualSize: 2 * conformance.DefaultVolumeSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	// A qcow2 whose backing file is a host path: no acceptable disk.
	backed, err := ocitest.QCOW2Backed(t.Context(), "/etc/hostname", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	invalid, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/conformance", Tag: "backed",
		LayerMediaType: ocitest.ArtifactType + ".qcow2", Layer: backed, VirtualSize: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	// The Fence row with host_addresses blocklists these (documentation
	// addresses); they are removed when the test ends. Its 198.51.100.0/24
	// is refused: a lost host's addresses are single IPs.
	ranges := []string{"192.0.2.10/32", "2001:db8::10/128"}
	removeRangesLater(t, ranges...)
	rt := newRuntime(t)
	conformance.VolumeRuntime(t, conformance.VolumeRuntimeFixture{
		Dial:             eritest.Dialer(eritest.Serve(t, rt.Register)),
		Source:           ociSourceOf(src.Reference),
		OtherSource:      ociSourceOf(other.Reference),
		OversizedSource:  ociSourceOf(oversized.Reference),
		UnpullableSource: ociSourceOf(registry.Host + "/disks/conformance:missing"),
		InvalidSource:    ociSourceOf(invalid.Reference),
		Eventually:       2 * time.Minute,
		PollInterval:     200 * time.Millisecond,
		HostAddresses:    []string{testHostAddr},
		OpenIncident:     openIncident(rt),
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
		CredentialWorks: func(t *testing.T, att string, credential []byte) bool { return credentialWorks(t, att, credential) },
	})

	listed := blocklistedRanges(t)
	for _, want := range []string{"192.0.2.10:0/32", "[2001:db8::10]:0/128"} {
		if !slices.Contains(listed, want) {
			t.Errorf("the host_addresses row did not blocklist %s: %v", want, listed)
		}
	}
	if slices.Contains(listed, "198.51.100.0:0/24") {
		t.Errorf("the host_addresses row blocklisted the range 198.51.100.0/24: %v", listed)
	}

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
