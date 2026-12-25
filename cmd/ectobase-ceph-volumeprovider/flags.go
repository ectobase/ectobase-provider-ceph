// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

const defaultRuntimeEndpoint = "unix:///run/ectobase/ceph-volume-runtime.sock"

// config is the parsed command line. The volumeprovider options lack
// central's config and the VolumeRuntime connection, which main builds.
type config struct {
	kubeconfig      string
	runtimeEndpoint string
	options         volumeprovider.Options
	ceph            rbdruntime.Config
	zap             zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs, finish := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return finish()
}

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns the config.
func newFlagSet() (*flag.FlagSet, func() (*config, error)) {
	fs := flag.NewFlagSet("ectobase-ceph-volumeprovider", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	var capacity, poolLabels, reachableFrom, cells string
	var leaderElect bool
	var cellCAs providercell.CAs

	// Core's volumeprovider flags, as cmd/ectobase-volumeprovider names them.
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "Kubeconfig of central; empty uses the in-cluster config or $KUBECONFIG.")
	fs.StringVar(&c.options.Pool, "pool", "", "VolumePool this volumeprovider serves (required).")
	fs.StringVar(&c.options.Provisioner, "provisioner", "", "Provisioner of the VolumeClasses the pool serves (required).")
	fs.StringVar(&capacity, "capacity", "", "Total size the pool offers, e.g. 10Ti (required).")
	fs.StringVar(&poolLabels, "pool-labels", "", "Topology labels of the VolumePool, as k=v,k2=v2.")
	fs.StringVar(&reachableFrom, "reachable-from", "", "Label selector over ComputeCell labels from which the pool's volumes can be attached; empty means every cell.")
	fs.DurationVar(&c.options.ResyncInterval, "resync-interval", volumeprovider.DefaultResyncInterval, "How often the endpoint is checked and the pool reported.")
	fs.DurationVar(&c.options.CallTimeout, "call-timeout", volumeprovider.DefaultCallTimeout, "How long one ERI call may take.")
	fs.DurationVar(&c.options.HandoverDeadline, "handover-deadline", volumeprovider.DefaultHandoverDeadline, "How long a live migration's target waits for the source's host to let go of a volume before the source is fenced.")
	fs.BoolVar(&leaderElect, "leader-elect", true, "Enable leader election in central, so one volumeprovider per pool is active.")
	fs.StringVar(&c.options.LeaderElectionNamespace, "leader-election-namespace", runtimev1alpha1.ProviderNamespace, "Namespace of the leader-election Lease in central: the providers' namespace, which the provider runs in.")
	fs.StringVar(&c.options.ProviderLeaseNamespace, "provider-lease-namespace", runtimev1alpha1.DefaultProviderLeaseNamespace, "Namespace of the provider Lease in central (volume-pool.<pool>), which the provider renews while it assesses the hosts.")
	fs.StringVar(&c.options.MetricsBindAddress, "metrics-bind-address", "0", "Address the metrics endpoint binds to; 0 disables it.")
	fs.Var(&cellCAs, "cell-ca", "The CA of a cell, <ComputeCell UID>=<PEM file>; repeatable, once per cell. A certificate of it speaks for the cell's hosts when they let go of a volume; without it their attachments end only by a Fence. The file is read again at every release.")
	fs.StringVar(&cells, "cells-config", "", "File with the cells this volumeprovider serves directly (YAML: cells: [{name, uid, kubeconfig, hostRanges}]); empty serves central alone. With cells the provider also starts, and goes on, while central is unreachable.")

	// The Ceph backend.
	fs.StringVar(&c.ceph.ConfPath, "ceph-conf", "/etc/ceph/ceph.conf", "ceph.conf of the cluster.")
	fs.StringVar(&c.ceph.KeyringPath, "ceph-keyring", "", "Keyring of --ceph-user (required).")
	fs.StringVar(&c.ceph.User, "ceph-user", "admin", "cephx user the provider acts as, without \"client.\" (caps: see the README).")
	fs.StringVar(&c.ceph.Pool, "ceph-pool", "", "RADOS pool of the VolumePool's volumes, with the rbd application (required).")
	fs.StringVar(&c.ceph.FenceRecordPool, "fence-record-pool", "", "RADOS pool of the Ceph cluster's one fence record, shared by every VolumePool's provider of the cluster; the first provider claims it, and one configured with another refuses to start. Empty: --ceph-pool.")
	fs.StringVar(&c.ceph.StateDir, "state-dir", "/var/lib/ectobase-ceph", "Scratch space for imports: needs room for the largest qcow2 layer.")
	fs.StringVar(&c.ceph.QemuImg, "qemu-img", "qemu-img", "qemu-img binary with the rbd driver.")
	fs.DurationVar(&c.ceph.LockTimeout, "lock-timeout", rbdruntime.DefaultLockTimeout, "How long a call waits for a volume's record lock.")
	fs.StringVar(&c.ceph.Prlimit, "prlimit", "prlimit", "util-linux prlimit, which runs qemu-img under resource limits.")
	fs.DurationVar(&c.ceph.RegistryIdleTimeout, "registry-idle-timeout", rbdruntime.DefaultRegistryIdleTimeout, "How long a layer download may receive nothing, and a source's resolution may take, before the import attempt fails.")
	fs.DurationVar(&c.ceph.ImportTimeout, "import-timeout", rbdruntime.DefaultImportTimeout, "How long one import attempt may take.")
	fs.IntVar(&c.ceph.MaxImportAttempts, "max-import-attempts", rbdruntime.DefaultMaxImportAttempts, "How many import attempts may fail before the volume FAILS.")
	fs.DurationVar(&c.ceph.ImportRetryBackoff, "import-retry-backoff", rbdruntime.DefaultImportRetryBackoff, "How long after a failed import attempt the next may start; doubled per failed attempt, up to 32 times.")
	fs.IntVar(&c.ceph.MaxConcurrentImports, "max-concurrent-imports", rbdruntime.DefaultMaxConcurrentImports, "How many imports run at once; more wait.")
	fs.Func("allowed-registry", "A host (any port) or host:port an import may reach: the registries, their token services and blob stores; repeatable. None: every host (filter the egress then).", func(v string) error {
		c.ceph.AllowedRegistries = append(c.ceph.AllowedRegistries, v)
		return nil
	})
	fs.DurationVar(&c.ceph.BlocklistDuration, "blocklist-duration", rbdruntime.DefaultBlocklistDuration, "The least time a revoked import user's qemu-img (a librbd client) stays on the OSD blocklist; the time is read from the cluster: the OSDs' ms_connection_idle_timeout plus twice the monitors' auth_service_ticket_ttl, plus 30m (logged at startup as \"blocklist expiry\"). A Fence blocklists an attachment's (krbd) client until 2106, the latest expiry Ceph represents, until its host says it is gone or an operator releases it (fence release).")
	fs.Func("storage-cidr", "A storage network (CIDR) of the hosts; repeatable. When set, a credential is good only from its host's addresses inside one, and a host without any gets none. None: any single address.", func(v string) error {
		p, err := parseNetwork(v)
		if err != nil {
			return err
		}
		c.ceph.StorageCIDRs = append(c.ceph.StorageCIDRs, p)
		return nil
	})
	fs.Func("client-range", "The network that the addresses made up for the clients of disks are drawn from, the same for every VolumePool of the Ceph cluster: no host, storage network or Ceph daemon may have an address in it. Empty: 100::/64 or 240.0.0.0/4, by the address family of the monitors.", func(v string) error {
		if v == "" {
			return nil
		}
		p, err := parseNetwork(v)
		if err == nil && p.Addr().BitLen()-p.Bits() < 16 {
			err = fmt.Errorf("%s is too small: at least 16 bits have to be free", v)
		}
		c.ceph.ClientRange = p
		return err
	})
	fs.DurationVar(&c.ceph.FenceSessionGrace, "fence-session-grace", rbdruntime.DefaultFenceSessionGrace, "How long the provider waits, while a fence incident is open, before it looks again whether a credential that was used before is in use: its client may be between monitors.")
	fs.DurationVar(&c.ceph.PurgeBudget, "purge-budget", rbdruntime.DefaultPurgeBudget, "How long one DeleteVolume purges before it answers Unavailable and leaves the rest to the next call.")
	fs.DurationVar(&c.ceph.SnapshotReapInterval, "snapshot-reap-interval", rbdruntime.DefaultSnapshotReapInterval, "How often every volume's snapshots (a holder's: ectobase makes none) are removed; negative: only at Publish, Unpublish and Fence.")
	fs.Int64Var(&c.ceph.ImportMinThroughput, "import-min-throughput", rbdruntime.DefaultImportMinThroughput, "Bytes per second a layer download must average over each --import-throughput-window after --import-throughput-grace; negative: no floor.")
	fs.DurationVar(&c.ceph.ImportThroughputWindow, "import-throughput-window", rbdruntime.DefaultImportThroughputWindow, "The window --import-min-throughput is averaged over.")
	fs.DurationVar(&c.ceph.ImportThroughputGrace, "import-throughput-grace", rbdruntime.DefaultImportThroughputGrace, "How long after a download's start the throughput floor applies.")
	fs.Func("plain-http-registry", "A registry (host:port) reached over plain HTTP; repeatable.", func(v string) error {
		c.ceph.PlainHTTPRegistries = append(c.ceph.PlainHTTPRegistries, v)
		return nil
	})
	fs.StringVar(&c.ceph.AttachmentKeyType, "attachment-key-type", "", "cephx key type of the attachments' users (client.ecto-*): aes or aes256k; empty: the monitors' auth_preferred_cipher. aes for hosts whose kernel cannot use aes256k keys (before Linux 7.0 and 6.18.66); the monitors must allow it (auth_allowed_ciphers).")
	fs.BoolVar(&c.ceph.ExperimentalWriterHandoff, "experimental-volume-writer-handoff", false, "Advertise live migration (eri.ectobase.dev/volume-writer-handoff), experimental: only on a Ceph release it was qualified on (20.2), with the hosts' kernels docs/operations.md lists. Off: core migrates no volume of the pool live.")
	fs.BoolVar(&c.ceph.EnableDelegation, "enable-delegation", false, "Advertise delegation (eri.ectobase.dev/delegation): central may give a cell a range of a volume's epochs. Off: every call is central's. Before it is turned off, or the provider goes back to a version without it, every delegation must have ended (docs/operations.md).")
	endBlocks := fs.Bool("end-fence-blocks", true, "End the block of a cut-off client once every OSD shows that it can write no more. For that the provider makes, for each pass, a cephx user with the right to every OSD (osd 'allow *'), and deletes it. Off: it makes no such user, and a block stays until the client's host says that no client is left, or an operator releases it (docs/operations.md).")
	fs.IntVar(&c.ceph.FenceObligationLimit, "fence-obligation-limit", rbdruntime.DefaultFenceObligationLimit, "How many fence obligations may be outstanding for one cell, over every pool of the Ceph cluster, before the cell gets no new authority (docs/operations.md).")
	fs.StringVar(&c.runtimeEndpoint, "runtime-endpoint", defaultRuntimeEndpoint, "Unix socket the in-process VolumeRuntime listens on; the volumeprovider dials it.")
	c.zap.BindFlags(fs)
	return fs, func() (*config, error) {
		if c.options.Pool == "" || c.options.Provisioner == "" || capacity == "" || c.ceph.KeyringPath == "" || c.ceph.Pool == "" {
			return nil, errors.New("--pool, --provisioner, --capacity, --ceph-keyring and --ceph-pool are required")
		}
		if err := rbdruntime.CheckKeyType(c.ceph.AttachmentKeyType); err != nil {
			return nil, fmt.Errorf("--attachment-key-type: %w", err)
		}
		if !strings.HasPrefix(c.runtimeEndpoint, "unix:///") {
			return nil, fmt.Errorf("--runtime-endpoint %q: must be a unix socket, unix:///abs/path", c.runtimeEndpoint)
		}
		if c.ceph.FenceObligationLimit < 1 {
			return nil, fmt.Errorf("--fence-obligation-limit %d: must be at least 1", c.ceph.FenceObligationLimit)
		}
		c.ceph.KeepFenceBlocks = !*endBlocks
		if err := cellCAs.Check(); err != nil {
			return nil, fmt.Errorf("--cell-ca: %w", err)
		}
		if cellCAs.String() != "" {
			c.ceph.CellCA = func(uid string) (*x509.CertPool, error) { return cellCAs.Roots(types.UID(uid)) }
		}
		if cells != "" {
			var err error
			if c.options.Cells, err = providercell.Load(cells); err != nil {
				return nil, fmt.Errorf("--cells-config: %w", err)
			}
		}
		q, err := resource.ParseQuantity(capacity)
		if err != nil {
			return nil, fmt.Errorf("--capacity: %w", err)
		}
		c.options.Capacity = q
		c.options.DisableLeaderElection = !leaderElect
		if poolLabels != "" {
			set, err := labels.ConvertSelectorToLabelsMap(poolLabels)
			if err != nil {
				return nil, fmt.Errorf("--pool-labels: %w", err)
			}
			c.options.Labels = set
		}
		if reachableFrom != "" {
			sel, err := metav1.ParseToLabelSelector(reachableFrom)
			if err != nil {
				return nil, fmt.Errorf("--reachable-from: %w", err)
			}
			c.options.ReachableFrom = sel
		}
		return c, nil
	}
}

// parseNetwork parses a CIDR network, without host bits.
func parseNetwork(v string) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(v)
	if err == nil && p != p.Masked() {
		err = fmt.Errorf("%s has host bits set; the network is %s", v, p.Masked())
	}
	return p, err
}
