// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// DefaultLockTimeout bounds how long a call waits for a volume's record lock.
const DefaultLockTimeout = 30 * time.Second

// DefaultRegistryIdleTimeout: see Config.RegistryIdleTimeout.
const DefaultRegistryIdleTimeout = 2 * time.Minute

// DefaultBlocklistDuration: see Config.BlocklistDuration. Twice Ceph's
// default service ticket lifetime (auth_service_ticket_ttl, 1 h).
const DefaultBlocklistDuration = 2 * time.Hour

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
	// RegistryIdleTimeout is how long a layer download may receive nothing
	// before the attempt fails (transiently: the next CreateVolume retries
	// it). Default DefaultRegistryIdleTimeout.
	RegistryIdleTimeout time.Duration
	// BlocklistDuration is how long Fence and Unpublish keep a revoked
	// client's addresses on the OSD blocklist. It must exceed the cluster's
	// auth_service_ticket_ttl: a revoked client keeps the service tickets it
	// holds, and their caps, until they expire. Default
	// DefaultBlocklistDuration.
	BlocklistDuration time.Duration
	// FenceBlocklistsHosts makes Fence also blocklist the whole IP address
	// (ip:0/0) of every client it blocklists, for the recovery of a lost
	// host: that cuts off any other client of the host too, such as one
	// without a monitor session left, which Fence cannot see. It also cuts
	// off every other volume's daemons on that host, so it is off by
	// default; the provider's own IP is never blocklisted.
	FenceBlocklistsHosts bool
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
	if c.User == "" {
		c.User = "admin"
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
	if c.BlocklistDuration <= 0 {
		c.BlocklistDuration = DefaultBlocklistDuration
	}
	if c.LockTimeout <= 0 {
		c.LockTimeout = DefaultLockTimeout
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
	return nil
}
