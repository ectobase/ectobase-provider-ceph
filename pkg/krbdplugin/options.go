// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// DefaultStateDir holds node.json. It must survive a reboot of the host
	// (CheckStateDir).
	DefaultStateDir = "/var/lib/ectobase/ceph-volumeplugin"
	// DefaultMapTimeout bounds a mapping: the kernel client's wait for the
	// monitors (its mount_timeout, in whole seconds) and, from the start of
	// the map, the wait for the new device.
	DefaultMapTimeout = 30 * time.Second
)

// Options configure a Plugin.
type Options struct {
	// StateDir holds node.json. Required. New creates it, mode 0700.
	StateDir string
	// DeviceGroup, a group name or id, may open the staged devices: they
	// are chowned to root and that group, mode 0660. Empty: root's, 0600.
	DeviceGroup string
	// MapTimeout: see DefaultMapTimeout.
	MapTimeout time.Duration
	// CertFile and KeyFile are the PEM files of the certificate that the host's
	// release statements are signed with (eri/statement), read at every Unstage.
	// Empty: Unstage answers no statement, and the backend releases the
	// attachment only after a Fence.
	CertFile, KeyFile string
	// Log receives staging events. Default slog.Default().
	Log *slog.Logger

	// kernel maps and unmaps; tests replace it. Default: sysfs.
	kernel kernel
	// dm is device-mapper; tests replace it. Default: its ioctls.
	dm devMapper
	// bootID reads the host's boot id; tests replace it.
	bootID func() (string, error)
	// drainTimeout is how long an Unstage waits for the requests of a device
	// before it is Unavailable; busyGrace how long for one to be closed.
	drainTimeout, busyGrace time.Duration
	// deviceGID is DeviceGroup's id, or -1.
	deviceGID int
}

func (o *Options) complete() error {
	if o.StateDir == "" {
		return errors.New("krbdplugin options: StateDir required")
	}
	abs, err := filepath.Abs(o.StateDir)
	if err != nil {
		return err
	}
	o.StateDir = abs
	if o.MapTimeout <= 0 {
		o.MapTimeout = DefaultMapTimeout
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.kernel == nil {
		o.kernel = &sysfsKernel{bus: "/sys/bus/rbd", dev: "/dev", mapTimeout: o.MapTimeout, nodeGrace: nodeGrace, mknod: mknod, log: o.Log}
	}
	if o.dm == nil {
		o.dm = &ioctlMapper{dev: "/dev", mknod: mknod}
	}
	if (o.CertFile == "") != (o.KeyFile == "") {
		return errors.New("krbdplugin options: CertFile and KeyFile go together")
	}
	if o.bootID == nil {
		o.bootID = func() (string, error) {
			b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
			return strings.TrimSpace(string(b)), err
		}
	}
	if o.drainTimeout <= 0 {
		o.drainTimeout = 10 * time.Second
	}
	if o.busyGrace <= 0 {
		o.busyGrace = busyGrace
	}
	o.deviceGID = -1
	if o.DeviceGroup != "" {
		gid, err := lookupGroup(o.DeviceGroup)
		if err != nil {
			return fmt.Errorf("krbdplugin options: DeviceGroup %q: %w", o.DeviceGroup, err)
		}
		o.deviceGID = gid
	}
	return nil
}

// CheckStateDir refuses a state directory on a memory file system, which a
// reboot empties: the plugin would then sign that it never staged what its guests
// had written.
func CheckStateDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return fmt.Errorf("the state directory %s: %w", dir, err)
	}
	if st.Type == unix.TMPFS_MAGIC || st.Type == unix.RAMFS_MAGIC {
		return fmt.Errorf("the state directory %s is in memory: it must survive a reboot of the host", dir)
	}
	return nil
}

// lookupGroup resolves a group name or numeric id.
func lookupGroup(g string) (int, error) {
	if gid, err := strconv.Atoi(g); err == nil {
		return gid, nil
	}
	grp, err := user.LookupGroup(g)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(grp.Gid)
}

// nodeGrace is how long a mapping's device node may take to appear before
// the agent makes it (sysfsKernel.awaitDevice): devtmpfs makes it as the
// device is added, udev changes it within a moment.
const nodeGrace = 2 * time.Second

// mknod is unix.Mknod.
func mknod(path string, mode uint32, dev uint64) error {
	return unix.Mknod(path, mode, int(dev))
}
