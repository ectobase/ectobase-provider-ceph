// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"crypto/x509"
	"fmt"
	"log/slog"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// DefaultLockTimeout bounds how long a call waits for a volume's record lock.
const DefaultLockTimeout = 30 * time.Second

// DefaultRegistryIdleTimeout: see Config.RegistryIdleTimeout.
const DefaultRegistryIdleTimeout = 2 * time.Minute

// Import defaults: see Config.ImportTimeout, MaxImportAttempts and
// ImportRetryBackoff.
const (
	DefaultImportTimeout      = 6 * time.Hour
	DefaultMaxImportAttempts  = 5
	DefaultImportRetryBackoff = 30 * time.Second
	// DefaultMaxConcurrentImports: see Config.MaxConcurrentImports.
	DefaultMaxConcurrentImports = 4
	// DefaultImportMinThroughput, DefaultImportThroughputWindow and
	// DefaultImportThroughputGrace: see Config.ImportMinThroughput.
	DefaultImportMinThroughput    = 1 << 20
	DefaultImportThroughputWindow = time.Minute
	DefaultImportThroughputGrace  = time.Minute
)

// DefaultBlocklistDuration: see Config.BlocklistDuration. Twice Ceph's
// default service ticket lifetime (auth_service_ticket_ttl, 1 h), plus a
// margin of 30 min: the expiry before it was read from the cluster. With
// Ceph's defaults the expiry read is 2 h 45 min.
const DefaultBlocklistDuration = 2*time.Hour + 30*time.Minute

// DefaultFenceSessionGrace: see Config.FenceSessionGrace.
const DefaultFenceSessionGrace = 10 * time.Second

// DefaultPurgeBudget: see Config.PurgeBudget.
const DefaultPurgeBudget = 20 * time.Second

// DefaultSnapshotReapInterval: see Config.SnapshotReapInterval.
const DefaultSnapshotReapInterval = 10 * time.Minute

// DefaultFenceObligationLimit: see Config.FenceObligationLimit. It is room for
// about three lost hosts with 100 volumes and two storage addresses each (an
// obligation per volume and address, and one per client). Ten cells at it are
// still cheap: with 10,000 obligations (3.7 MB) a change of the record took
// 45 ms and the check of a grant 49 ms on the test cluster, with 1,000 about
// 20 ms and 7 ms.
const DefaultFenceObligationLimit = 1000

// Config configures a Runtime.
type Config struct {
	// ConfPath is the ceph.conf the provider connects with. Required.
	ConfPath string
	// KeyringPath is User's keyring. Required.
	KeyringPath string
	// User is the cephx user the provider acts as, without "client.".
	// Default "admin". Its caps: see the README.
	User string
	// Pool is the RADOS pool of the VolumePool's volumes; it must exist and
	// have the rbd application. Required.
	Pool string
	// StateDir holds scratch files: qcow2 layers being imported, and the
	// conf qemu-img uses. Required; created with mode 0700.
	StateDir string
	// QemuImg is the qemu-img binary, built with the rbd driver. Default
	// "qemu-img" from PATH.
	QemuImg string
	// Prlimit is util-linux's prlimit, which runs qemu-img under resource
	// limits: qemu-img parses untrusted images. Default "prlimit" from PATH.
	Prlimit string
	// PlainHTTPRegistries are registries (host:port) reached over plain
	// HTTP, e.g. a test registry. Every other registry is reached over HTTPS.
	PlainHTTPRegistries []string
	// AllowedRegistries, when set, are the only registries an import may
	// reach: hosts ("registry.example.com", any port) or host:port. Every
	// request is checked, redirects (e.g. to a blob store) and token
	// services included, so list those too. A source elsewhere FAILS. Empty
	// allows every registry: filter the provider's egress then.
	AllowedRegistries []string
	// RegistryIdleTimeout is how long a layer download may receive nothing,
	// and how long the source's resolution (its manifest, or index and
	// manifest) may take, before the attempt fails (transiently: the next
	// CreateVolume retries it). Default DefaultRegistryIdleTimeout.
	RegistryIdleTimeout time.Duration
	// BlocklistDuration is the least time an import's end keeps its
	// revoked qemu-img client's addresses on the OSD blocklist. The time is
	// read from the cluster (blocklistExpiry): its OSDs'
	// ms_connection_idle_timeout plus twice its monitors'
	// auth_service_ticket_ttl, plus 30 min. That bound serves qemu-img
	// only: the provider kills it when the import ends, and it is a librbd
	// client, which stays cut off once it learned it is blocklisted. An attachment's client is krbd, which does
	// not: a Fence blocklists it until 2106 (fence obligations,
	// obligations.go). Raise it for options set outside the
	// configuration database (a daemon's ceph.conf). Default
	// DefaultBlocklistDuration.
	BlocklistDuration time.Duration
	// StorageCIDRs, when set, are the hosts' storage networks. A credential is good
	// from the addresses of its host in them only; the others are logged and left
	// out. Empty: from every address that its host reports.
	StorageCIDRs []netip.Prefix
	// ClientRange is where the addresses made up for the clients are drawn from
	// (clientaddr.go). No host, storage network or Ceph daemon may have an address
	// in it, and every VolumePool of the cluster needs the same. Default 100::/64 or
	// 240.0.0.0/4, by the address family of the monitors.
	ClientRange netip.Prefix
	// ImportMinThroughput, in bytes per second, is the least a layer
	// download must average over every ImportThroughputWindow after
	// ImportThroughputGrace, else the attempt fails (transiently): a
	// registry that sends a byte now and then never idles, and would hold an
	// import slot for ImportTimeout times MaxImportAttempts. Negative: no
	// floor. Default DefaultImportMinThroughput (1 MiB/s, over a minute,
	// after a minute).
	ImportMinThroughput    int64
	ImportThroughputWindow time.Duration
	ImportThroughputGrace  time.Duration
	// FenceSessionGrace is how long the provider waits, while an incident is open,
	// before it looks again whether a credential that was used before is in use
	// (revokeUnused): a client hunting for a monitor during a failover has no
	// session for a moment. Default DefaultFenceSessionGrace.
	FenceSessionGrace time.Duration
	// ImportTimeout bounds one import attempt, from the source's
	// resolution to the end of its conversion. Default DefaultImportTimeout.
	ImportTimeout time.Duration
	// MaxImportAttempts is how many import attempts may fail before the
	// volume FAILS. Default DefaultMaxImportAttempts.
	MaxImportAttempts int
	// ImportRetryBackoff is how long after a failed attempt the next may
	// start; it doubles with each failed attempt, up to 32 times. Default
	// DefaultImportRetryBackoff.
	ImportRetryBackoff time.Duration
	// MaxConcurrentImports bounds the imports that run at once; more wait,
	// their volumes PROVISIONING. Default DefaultMaxConcurrentImports.
	MaxConcurrentImports int
	// PurgeBudget bounds how long one DeleteVolume purges the volume's
	// namespace before it answers Unavailable and leaves the rest to the
	// next call; a call with a closer deadline purges for three quarters of
	// the time it has left. Default DefaultPurgeBudget.
	PurgeBudget time.Duration
	// SnapshotReapInterval is how often the provider removes every
	// volume's snapshots, which only a holder can have made (ectobase makes
	// none) and which pin data in the pool every volume shares; Publish,
	// Unpublish and Fence remove them too. Negative: only those. Default
	// DefaultSnapshotReapInterval.
	SnapshotReapInterval time.Duration
	// AttachmentKeyType is the cephx key type of the attachments' users
	// (client.ecto-<attachment>), as Ceph names it for get-or-create's
	// key_type: "aes" or "aes256k". Empty: the monitors'
	// auth_preferred_cipher, aes256k on a new Ceph 20 cluster. A kernel
	// client before Linux 7.0 (and 6.18.66) cannot use an aes256k key: for
	// such hosts set "aes", which the monitors must allow
	// (auth_allowed_ciphers), or Publish is FAILED_PRECONDITION. A user
	// that exists keeps its key. The imports' users (qemu-img, librbd) keep
	// the monitors' type.
	AttachmentKeyType string
	// CellCA returns the CA of the ComputeCell with that UID: a certificate of
	// it speaks for the cell's hosts when they let go of a volume
	// (statement.go). It is the operator's configuration, asked at every
	// release. Nil, or an error: no statement of the cell's hosts counts, and
	// their attachments end only by a Fence.
	CellCA func(cellUID string) (*x509.CertPool, error)
	// ExperimentalWriterHandoff advertises live migration
	// (eri.ectobase.dev/volume-writer-handoff) when every daemon of the cluster
	// runs a Ceph release it was qualified on (QualifiedCephReleases).
	// Experimental: qualified by a reduced run only (docs/operations.md), with
	// the krbd kernels documented there. Off: a target's Promote works all the
	// same, but core migrates no volume of the pool live.
	ExperimentalWriterHandoff bool
	// EnableDelegation implements Delegate and advertises the capability
	// (eri.ectobase.dev/delegation; delegation.go). Off, Delegate is
	// Unimplemented; a delegation on record stands all the same.
	EnableDelegation bool
	// FenceObligationLimit is how many fence obligations may stand for one
	// ComputeCell, over every pool of the Ceph cluster, before the cell gets
	// no new authority (limit.go). Default DefaultFenceObligationLimit.
	FenceObligationLimit int
	// FenceAuditInterval is how often every fence obligation's blocklist
	// entry is checked, and added again if it is missing (a data-integrity
	// incident when it was installed: FenceIncident); the first check runs
	// at startup, and an owed entry listed to lapse is looked at again as
	// it lapses. Negative: none, not even at startup (tests only). Default
	// DefaultFenceAuditInterval.
	FenceAuditInterval time.Duration
	// FenceIncident, when set, receives every incident the checks open,
	// besides the log (an error).
	FenceIncident func(FenceIncident)
	// FenceIntegrity, when set, receives the pool's FenceIntegrityHealthy
	// condition after every audit: False while an incident that touches
	// one of the pool's obligations is open (not acknowledged).
	FenceIntegrity func(FenceIntegrity)
	// KeepFenceBlocks: no block ends by itself (blockend.go), and no asking user is
	// ever made. A block then stays until the client's host says that no client is left, or
	// an operator releases it.
	KeepFenceBlocks bool
	// BlocksHeld, when set, receives how many blocks of the pool cannot end by
	// themselves, for each of HeldReasons, after every pass (blockend.go).
	BlocksHeld func(map[string]int)
	// FenceRecordPool is the RADOS pool of the cluster's one fence record,
	// shared by every VolumePool's provider of the cluster (home.go): the
	// first provider claims it, and a provider configured with another
	// refuses to start. Default Pool.
	FenceRecordPool string
	// LockTimeout: see DefaultLockTimeout.
	LockTimeout time.Duration
	// Log receives import and fence events. Default slog.Default().
	Log *slog.Logger
}

// complete validates c, fills in its defaults and makes its paths absolute.
func (c *Config) complete() error {
	var missing []string
	for name, v := range map[string]string{"ConfPath": c.ConfPath, "KeyringPath": c.KeyringPath, "Pool": c.Pool, "StateDir": c.StateDir} {
		if v == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("rbdruntime config: %s required", strings.Join(slices.Sorted(slices.Values(missing)), ", "))
	}
	for _, p := range []*string{&c.ConfPath, &c.KeyringPath, &c.StateDir} {
		abs, err := filepath.Abs(*p)
		if err != nil {
			return err
		}
		*p = abs
	}
	if err := CheckKeyType(c.AttachmentKeyType); err != nil {
		return fmt.Errorf("rbdruntime config: AttachmentKeyType: %w", err)
	}
	if c.User == "" {
		c.User = "admin"
	}
	for i, p := range c.StorageCIDRs {
		if !p.IsValid() {
			return fmt.Errorf("rbdruntime config: StorageCIDRs[%d] is not a valid prefix", i)
		}
		c.StorageCIDRs[i] = p.Masked()
	}
	if c.QemuImg == "" {
		c.QemuImg = "qemu-img"
	}
	if c.Prlimit == "" {
		c.Prlimit = "prlimit"
	}
	if c.RegistryIdleTimeout <= 0 {
		c.RegistryIdleTimeout = DefaultRegistryIdleTimeout
	}
	if c.ImportMinThroughput == 0 {
		c.ImportMinThroughput = DefaultImportMinThroughput
	}
	if c.ImportThroughputWindow <= 0 {
		c.ImportThroughputWindow = DefaultImportThroughputWindow
	}
	if c.ImportThroughputGrace <= 0 {
		c.ImportThroughputGrace = DefaultImportThroughputGrace
	}
	if c.ImportTimeout <= 0 {
		c.ImportTimeout = DefaultImportTimeout
	}
	if c.MaxImportAttempts <= 0 {
		c.MaxImportAttempts = DefaultMaxImportAttempts
	}
	if c.ImportRetryBackoff <= 0 {
		c.ImportRetryBackoff = DefaultImportRetryBackoff
	}
	if c.BlocklistDuration <= 0 {
		c.BlocklistDuration = DefaultBlocklistDuration
	}
	if c.FenceAuditInterval == 0 {
		c.FenceAuditInterval = DefaultFenceAuditInterval
	}
	if c.FenceObligationLimit <= 0 {
		c.FenceObligationLimit = DefaultFenceObligationLimit
	}
	if c.FenceRecordPool == "" {
		c.FenceRecordPool = c.Pool
	}
	if c.MaxConcurrentImports <= 0 {
		c.MaxConcurrentImports = DefaultMaxConcurrentImports
	}
	if c.SnapshotReapInterval == 0 {
		c.SnapshotReapInterval = DefaultSnapshotReapInterval
	}
	if c.FenceSessionGrace <= 0 {
		c.FenceSessionGrace = DefaultFenceSessionGrace
	}
	if c.PurgeBudget <= 0 {
		c.PurgeBudget = DefaultPurgeBudget
	}
	if c.LockTimeout <= 0 {
		c.LockTimeout = DefaultLockTimeout
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
	return nil
}

// KeyTypes are the cephx key types AttachmentKeyType takes, as Ceph names
// them.
var KeyTypes = []string{"aes", "aes256k"}

// CheckKeyType checks that kt is one of KeyTypes, or empty (the monitors'
// preferred type).
func CheckKeyType(kt string) error {
	if kt != "" && !slices.Contains(KeyTypes, kt) {
		return fmt.Errorf("key type %q: want one of %s, or empty for the monitors' auth_preferred_cipher", kt, strings.Join(KeyTypes, ", "))
	}
	return nil
}
