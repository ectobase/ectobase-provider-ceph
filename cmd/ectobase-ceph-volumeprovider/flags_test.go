// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

var required = []string{
	"--pool=ceph-a", "--provisioner=ceph.ectobase.dev", "--capacity=10Ti",
	"--ceph-keyring=/etc/ceph/ceph.client.ectobase.keyring", "--ceph-pool=volumes",
	"--cell-certificate-dir=/certs", "--known-cells=/known", "--known-cells-configmap=ns/known",
}

func TestParseFlags(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required),
		"--ceph-user=ectobase", "--plain-http-registry=reg:5000", "--plain-http-registry=reg2:5000", "--leader-elect=false"))
	if err != nil {
		t.Fatal(err)
	}
	o := c.options
	if o.Pool != "ceph-a" || o.Provisioner != "ceph.ectobase.dev" || o.Capacity.String() != "10Ti" || !o.DisableLeaderElection {
		t.Fatalf("volumeprovider options %+v", o)
	}
	ceph := c.ceph
	if ceph.ConfPath != "/etc/ceph/ceph.conf" || ceph.KeyringPath != "/etc/ceph/ceph.client.ectobase.keyring" ||
		ceph.User != "ectobase" || ceph.Pool != "volumes" || ceph.StateDir != "/var/lib/ectobase-ceph" || ceph.QemuImg != "qemu-img" {
		t.Fatalf("ceph config %+v", ceph)
	}
	if !slices.Equal(ceph.PlainHTTPRegistries, []string{"reg:5000", "reg2:5000"}) {
		t.Fatalf("plain-HTTP registries %v", ceph.PlainHTTPRegistries)
	}
	if c.cells.CertificateDir != "/certs" || c.cells.KnownCells != "/known" || c.cells.ConfigMap.String() != "ns/known" {
		t.Fatalf("the cells %+v", c.cells)
	}
	if c.runtimeEndpoint != "unix:///run/ectobase/ceph-volume-runtime.sock" {
		t.Fatalf("runtime endpoint %q", c.runtimeEndpoint)
	}
}

func TestParseFlagsRequired(t *testing.T) {
	for i, flag := range required {
		args := slices.Delete(slices.Clone(required), i, i+1)
		name := strings.SplitN(flag, "=", 2)[0]
		if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("parseFlags without %s: %v", name, err)
		}
	}
}

func TestParseFlagsRuntimeEndpointIsAUnixSocket(t *testing.T) {
	if _, err := parseFlags(append(slices.Clone(required), "--runtime-endpoint=tcp://127.0.0.1:5000")); err == nil {
		t.Fatal("a TCP runtime endpoint was accepted")
	}
}

func TestParseFlagsRejects(t *testing.T) {
	tests := map[string]string{
		"bad capacity":       "--capacity=lots",
		"bad pool label":     "--pool-labels=zone",
		"bad reachable-from": "--reachable-from=zone in a",
		"unknown flag":       "--bogus",
		"no obligations":     "--fence-obligation-limit=0",
	}
	for name, arg := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := parseFlags(append(slices.Clone(required), arg)); err == nil {
				t.Fatalf("parseFlags with %s succeeded", arg)
			}
		})
	}
}

// TestParseFlagsCoreDefaults: the core flags keep core's defaults, except
// the leader-election Lease, which is in the providers' namespace the
// provider runs in.
func TestParseFlagsCoreDefaults(t *testing.T) {
	c, err := parseFlags(slices.Clone(required))
	if err != nil {
		t.Fatal(err)
	}
	o := c.options
	if o.DisableLeaderElection || o.LeaderElectionNamespace != runtimev1alpha1.ProviderNamespace ||
		o.ResyncInterval != volumeprovider.DefaultResyncInterval || o.CallTimeout != volumeprovider.DefaultCallTimeout ||
		o.HandoverDeadline != volumeprovider.DefaultHandoverDeadline ||
		o.MetricsBindAddress != "0" || o.ReachableFrom != nil || o.Labels != nil {
		t.Fatalf("defaults %+v", o)
	}
	if c.ceph.User != "admin" || c.ceph.LockTimeout != rbdruntime.DefaultLockTimeout || c.ceph.KeepFenceBlocks ||
		c.ceph.FenceObligationLimit != rbdruntime.DefaultFenceObligationLimit {
		t.Fatalf("ceph defaults %+v", c.ceph)
	}
}

// TestParseFlagsHandoverDeadline: how long a live migration waits for its source
// is the operator's to set.
func TestParseFlagsHandoverDeadline(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--handover-deadline=8s"))
	if err != nil || c.options.HandoverDeadline != 8*time.Second {
		t.Fatalf("--handover-deadline=8s: %v, %+v", err, c)
	}
}

// TestParseFlagsEndFenceBlocks: an operator can keep the blocks from ending by
// themselves.
func TestParseFlagsEndFenceBlocks(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--end-fence-blocks=false"))
	if err != nil || !c.ceph.KeepFenceBlocks {
		t.Fatalf("--end-fence-blocks=false: %v, %+v", err, c)
	}
}

// TestParseFlagsImportsAndFencing: the rbdruntime knobs for imports and
// fencing are flags.
func TestParseFlagsImportsAndFencing(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required),
		"--prlimit=/usr/bin/prlimit", "--registry-idle-timeout=45s", "--import-timeout=3h",
		"--max-import-attempts=7", "--import-retry-backoff=1m", "--max-concurrent-imports=2",
		"--allowed-registry=registry.example.com", "--allowed-registry=cdn.example.com:443",
		"--blocklist-duration=4h", "--fence-session-grace=3s", "--purge-budget=5s",
		"--snapshot-reap-interval=-1s", "--import-min-throughput=65536", "--import-throughput-window=30s", "--import-throughput-grace=2m"))
	if err != nil {
		t.Fatal(err)
	}
	ceph := c.ceph
	if ceph.Prlimit != "/usr/bin/prlimit" || ceph.RegistryIdleTimeout != 45*time.Second || ceph.ImportTimeout != 3*time.Hour ||
		ceph.MaxImportAttempts != 7 || ceph.ImportRetryBackoff != time.Minute || ceph.MaxConcurrentImports != 2 ||
		ceph.BlocklistDuration != 4*time.Hour || ceph.FenceSessionGrace != 3*time.Second ||
		ceph.PurgeBudget != 5*time.Second || ceph.SnapshotReapInterval != -time.Second || ceph.ImportMinThroughput != 65536 ||
		ceph.ImportThroughputWindow != 30*time.Second || ceph.ImportThroughputGrace != 2*time.Minute {
		t.Fatalf("ceph config %+v", ceph)
	}
	if !slices.Equal(ceph.AllowedRegistries, []string{"registry.example.com", "cdn.example.com:443"}) {
		t.Fatalf("allowed registries %v", ceph.AllowedRegistries)
	}

	d, err := parseFlags(slices.Clone(required))
	if err != nil {
		t.Fatal(err)
	}
	if d.ceph.Prlimit != "prlimit" || d.ceph.RegistryIdleTimeout != rbdruntime.DefaultRegistryIdleTimeout ||
		d.ceph.ImportTimeout != rbdruntime.DefaultImportTimeout || d.ceph.MaxImportAttempts != rbdruntime.DefaultMaxImportAttempts ||
		d.ceph.ImportRetryBackoff != rbdruntime.DefaultImportRetryBackoff || d.ceph.MaxConcurrentImports != rbdruntime.DefaultMaxConcurrentImports ||
		d.ceph.BlocklistDuration != rbdruntime.DefaultBlocklistDuration || d.ceph.AllowedRegistries != nil ||
		d.ceph.FenceSessionGrace != rbdruntime.DefaultFenceSessionGrace || d.ceph.PurgeBudget != rbdruntime.DefaultPurgeBudget ||
		d.ceph.SnapshotReapInterval != rbdruntime.DefaultSnapshotReapInterval || d.ceph.ImportMinThroughput != rbdruntime.DefaultImportMinThroughput ||
		d.ceph.ImportThroughputWindow != rbdruntime.DefaultImportThroughputWindow || d.ceph.ImportThroughputGrace != rbdruntime.DefaultImportThroughputGrace {
		t.Fatalf("ceph defaults %+v", d.ceph)
	}
}

// TestParseFlagsStorageCIDR: --storage-cidr is repeatable, takes IPv4 and
// IPv6 networks, and refuses anything else; none by default.
func TestParseFlagsStorageCIDR(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--storage-cidr=10.20.0.0/16", "--storage-cidr=fd20::/64"))
	if err != nil {
		t.Fatal(err)
	}
	want := []netip.Prefix{netip.MustParsePrefix("10.20.0.0/16"), netip.MustParsePrefix("fd20::/64")}
	if !slices.Equal(c.ceph.StorageCIDRs, want) {
		t.Fatalf("storage CIDRs %v, want %v", c.ceph.StorageCIDRs, want)
	}
	for _, bad := range []string{"10.20.0.0", "10.20.0.0/33", "storage", "10.20.0.1/16"} {
		if _, err := parseFlags(append(slices.Clone(required), "--storage-cidr="+bad)); err == nil {
			t.Errorf("--storage-cidr=%s was accepted", bad)
		}
	}
	d, err := parseFlags(slices.Clone(required))
	if err != nil {
		t.Fatal(err)
	}
	if d.ceph.StorageCIDRs != nil {
		t.Fatalf("default storage CIDRs %v", d.ceph.StorageCIDRs)
	}
}

// TestParseFlagsClientRange: --client-range takes one network that is large
// enough; none by default, also if it is empty.
func TestParseFlagsClientRange(t *testing.T) {
	for v, want := range map[string]netip.Prefix{"--client-range=198.18.0.0/15": netip.MustParsePrefix("198.18.0.0/15"), "--client-range=": {}, "--ceph-user=admin": {}} {
		c, err := parseFlags(append(slices.Clone(required), v))
		if err != nil || c.ceph.ClientRange != want {
			t.Errorf("%s: range %v, %v; want %v", v, c.ceph.ClientRange, err, want)
		}
	}
	for _, bad := range []string{"10.20.0.1/8", "10.0.0.0/24", "all"} {
		if _, err := parseFlags(append(slices.Clone(required), "--client-range="+bad)); err == nil {
			t.Errorf("--client-range=%s was accepted", bad)
		}
	}
}

// TestParseFlagsAttachmentKeyType: --attachment-key-type takes Ceph's key
// type names; none by default (the monitors' preferred type).
func TestParseFlagsAttachmentKeyType(t *testing.T) {
	for _, kt := range []string{"aes", "aes256k"} {
		c, err := parseFlags(append(slices.Clone(required), "--attachment-key-type="+kt))
		if err != nil || c.ceph.AttachmentKeyType != kt {
			t.Errorf("--attachment-key-type=%s: %v, %+v", kt, err, c)
		}
	}
	for _, bad := range []string{"AES", "des", "none", "preferred"} {
		if _, err := parseFlags(append(slices.Clone(required), "--attachment-key-type="+bad)); err == nil {
			t.Errorf("--attachment-key-type=%s was accepted", bad)
		}
	}
	d, err := parseFlags(slices.Clone(required))
	if err != nil || d.ceph.AttachmentKeyType != "" {
		t.Fatalf("the default: %v, %q", err, d.ceph.AttachmentKeyType)
	}
}

func TestParseFenceFlags(t *testing.T) {
	base := []string{"--ceph-keyring=/k", "--ceph-pool=volumes"}
	c, err := parseFenceFlags(append([]string{"release"}, append(base, "--obligation=7-0a1b2c3d", "--obligation=9-0e0f1011", "--as-of=12", "--evidence=rebooted", "--note=host A rebooted, checked by ops", "--fence-record-pool=fences")...))
	if err != nil {
		t.Fatal(err)
	}
	r := c.release
	if c.verb != "release" || c.ceph.Pool != "volumes" || c.ceph.FenceRecordPool != "fences" || c.ceph.KeyringPath != "/k" || c.ceph.User != "admin" ||
		!slices.Equal(r.Obligations, []string{"7-0a1b2c3d", "9-0e0f1011"}) || r.AsOf != 12 || r.Evidence != rbdruntime.EvidenceRebooted || r.Note == "" {
		t.Fatalf("parsed %+v", c)
	}
	if c, err := parseFenceFlags(append([]string{"release"}, append(base, "--obligation=1-aa", "--as-of=1", "--evidence=forced", "--note=n")...)); err != nil || c.release.Evidence != rbdruntime.EvidenceForced {
		t.Fatalf("a forced release: %+v, %v", c, err)
	}
	a, err := parseFenceFlags(append([]string{"acknowledge"}, append(base, "--incident=incident-3-aa", "--note=data checked by ops")...))
	if err != nil || a.verb != "acknowledge" || !slices.Equal(a.incidents, []string{"incident-3-aa"}) || a.note == "" {
		t.Fatalf("fence acknowledge: %+v, %v", a, err)
	}
	for _, verb := range []string{"list", "audit", "incidents"} {
		if c, err := parseFenceFlags(append([]string{verb}, base...)); err != nil || c.verb != verb {
			t.Fatalf("fence %s: %+v, %v", verb, c, err)
		}
	}
	for _, args := range [][]string{
		{"remove"},
		{"list", "--ceph-pool=volumes"},
		{"list", "--obligation=1-aa", "--ceph-keyring=/k", "--ceph-pool=volumes"},
		append([]string{"release", "--volume=v1", "--evidence=rebooted", "--note=n", "--as-of=1"}, base...),
		append([]string{"release", "--obligation=1-aa", "--evidence=rebooted", "--note=n"}, base...),
		append([]string{"release", "--obligation=1-aa", "--as-of=1", "--note=n"}, base...),
		append([]string{"release", "--obligation=1-aa", "--as-of=1", "--evidence=rebooted"}, base...),
		append([]string{"release", "--as-of=1", "--evidence=rebooted", "--note=n"}, base...),
		append([]string{"acknowledge", "--incident=i"}, base...),
		append([]string{"acknowledge", "--note=n"}, base...),
	} {
		if _, err := parseFenceFlags(args); err == nil {
			t.Errorf("fence %v parsed", args)
		}
	}
	for _, args := range [][]string{nil, {"--help"}, {"help"}} {
		if _, err := parseFenceFlags(args); !errors.Is(err, flag.ErrHelp) {
			t.Errorf("fence %v: %v, want the usage", args, err)
		}
	}
}

func TestParseVolumeFlags(t *testing.T) {
	base := []string{"--ceph-keyring=/k", "--ceph-pool=volumes"}
	c, err := parseVolumeFlags(append([]string{"resolve-integrity"}, append(base, "--incident=incident-3-aa", "--volume=v1", "--volume=v2", "--by=alice", "--note=fsck clean")...))
	if err != nil {
		t.Fatal(err)
	}
	r := c.resolve
	if c.cmd != "volume" || c.verb != "resolve-integrity" || r.Incident != "incident-3-aa" || !slices.Equal(r.Volumes, []string{"v1", "v2"}) || r.By != "alice" || r.Note != "fsck clean" {
		t.Fatalf("parsed %+v", c)
	}
	if c, err := parseVolumeFlags(append([]string{"integrity"}, base...)); err != nil || c.verb != "integrity" {
		t.Fatalf("volume integrity: %+v, %v", c, err)
	}
	for _, args := range [][]string{
		{"resolve"},
		append([]string{"acknowledge", "--incident=i", "--note=n"}, base...),
		append([]string{"resolve-integrity", "--volume=v1", "--by=a", "--note=n"}, base...),
		append([]string{"resolve-integrity", "--incident=i", "--by=a", "--note=n"}, base...),
		append([]string{"resolve-integrity", "--incident=i", "--volume=v1", "--note=n"}, base...),
		append([]string{"resolve-integrity", "--incident=i", "--volume=v1", "--by=a"}, base...),
	} {
		if _, err := parseVolumeFlags(args); err == nil {
			t.Errorf("volume %v parsed", args)
		}
	}
	// The fence acknowledgement takes no volume: it resolves none.
	if _, err := parseFenceFlags(append([]string{"acknowledge", "--incident=i", "--note=n", "--volume=v1"}, base...)); err == nil {
		t.Error("fence acknowledge --volume parsed")
	}
}

func TestEventNote(t *testing.T) {
	long := strings.Repeat("x", 2000)
	if n := eventNote(long); len(n) != 1024 || !strings.HasSuffix(n, "...") {
		t.Fatalf("a 2000-byte note became %d bytes", len(n))
	}
	if eventNote("short") != "short" {
		t.Fatal("a short note changed")
	}
}

// TestObligationGauges: a cell's count goes with its last obligation, and stays
// what it was while the record is lost.
func TestObligationGauges(t *testing.T) {
	defer setIntegrity(rbdruntime.FenceIntegrity{Healthy: true, Obligations: map[string]int{}})
	series := func() map[string]float64 {
		t.Helper()
		families, err := ctrlmetrics.Registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]float64{}
		for _, f := range families {
			if f.GetName() == "ectobase_ceph_fence_obligations" {
				for _, m := range f.GetMetric() {
					got[m.GetLabel()[0].GetValue()] = m.GetGauge().GetValue()
				}
			}
		}
		return got
	}
	setIntegrity(rbdruntime.FenceIntegrity{Healthy: true, Obligations: map[string]int{"a": 2, "b": 1}})
	setIntegrity(rbdruntime.FenceIntegrity{Healthy: true, Obligations: map[string]int{"a": 3}})
	setIntegrity(rbdruntime.FenceIntegrity{Reason: rbdruntime.ReasonFenceRecordLost})
	if got := series(); !maps.Equal(got, map[string]float64{"a": 3}) {
		t.Fatalf("the gauges are %v, want a: 3", got)
	}
}
