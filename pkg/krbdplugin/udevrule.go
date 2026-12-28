// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/deploy/udev"
)

// UdevDir is udev's directory on the host. It is empty after a boot.
const UdevDir = "/run/udev"

// udevRereads is how long udev may go on with the rules it has: with an event it looks
// for changed ones, but only 3 s after it last did (systemd's manager_reload).
const udevRereads = 3500 * time.Millisecond

// InstallUdevRule puts the rule that keeps the host off the content of the guests' disks
// (deploy/udev) into dir, the host's UdevDir, and returns once udev goes by it. So the
// rule holds for whatever is mapped after that. A file of the same name in
// /etc/udev/rules.d takes its place.
//
// udev is not told to read it: the protocol of its control socket is another one since
// systemd 262. It finds the file by itself, in time.
//
// Without the rule the host may have a disk open for good, or write to it. But no other
// host gets the disk any sooner, and a plugin that does not serve could not let go of a
// disk either. So a failure is only logged.
func InstallUdevRule(ctx context.Context, dir string, log *slog.Logger) {
	path := filepath.Join(dir, "rules.d", udev.DisksFile)
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		log.Info("this host has no udev, so no rule for the guests' disks", "missing", dir)
		return
	}
	wrote, err := writeUdevRule(path)
	if err != nil {
		log.Error("the udev rule for the guests' disks is not installed: a host with LVM or mdadm may start what a guest has on its disk, and not let go of it (https://ceph.ectobase.dev/install/hosts/#udev)", "file", path, "error", err)
		return
	}
	// The socket is there while udev runs, or can be started. Since systemd 262 it is a
	// symlink.
	if _, err := os.Lstat(filepath.Join(dir, "control")); err != nil {
		log.Info("no udev runs on this host: the rule for the guests' disks is there for one that starts", "file", path, "wrote", wrote)
		return
	}
	log.Info("the host's udev leaves the guests' disks alone", "file", path, "wrote", wrote)
	fi, err := os.Stat(path)
	if err != nil {
		return
	}
	// By the file's age: the plugin that wrote it may have died before udev read it.
	select {
	case <-ctx.Done():
	case <-time.After(min(udevRereads-time.Since(fi.ModTime()), udevRereads)):
	}
}

// writeUdevRule writes the rule to path unless it is there. udev sees the whole file or
// none, and a changed directory, by which older versions tell that there is a new rule.
func writeUdevRule(path string) (wrote bool, err error) {
	if b, err := os.ReadFile(path); err == nil && string(b) == udev.Disks {
		return false, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return false, err
	}
	next := path + ".new" // udev reads only *.rules
	if err := os.WriteFile(next, []byte(udev.Disks), 0o644); err != nil {
		return false, err
	}
	if err := errors.Join(os.Chmod(next, 0o644), os.Rename(next, path)); err != nil {
		_ = os.Remove(next)
		return false, err
	}
	return true, nil
}
