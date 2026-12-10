// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"time"
)

const (
	// DefaultStateDir is short, for unix socket paths (Decision 6).
	DefaultStateDir = "/run/ectobase/ceph-volumenode"
	// DefaultStartTimeout bounds how long a daemon may take to serve its
	// socket.
	DefaultStartTimeout = 30 * time.Second
	// DefaultStopTimeout is how long a daemon gets after SIGTERM.
	DefaultStopTimeout = 10 * time.Second
)

// Options configure a Node.
type Options struct {
	// StateDir holds node.json and the stagings. Required. New creates it
	// and sets its mode: 0700, or 0710 with a SocketGroup.
	StateDir string
	// QemuStorageDaemon is the qemu-storage-daemon binary, built with the
	// rbd driver. Default "qemu-storage-daemon" from PATH.
	QemuStorageDaemon string
	// SocketGroup, a group name or id, may open the vhost-user-blk
	// sockets: the state and staging directories are 0710 and the sockets
	// 0660, all of that group. Empty: everything is the agent's alone
	// (directories 0700), and the hypervisor must run as the agent's uid.
	// Either way the keyrings and ceph.conf stay 0600. The agent must be a
	// member of the group (or root) to give its files to it.
	SocketGroup string
	// StartTimeout: see DefaultStartTimeout.
	StartTimeout time.Duration
	// StopTimeout: see DefaultStopTimeout.
	StopTimeout time.Duration
	// Log receives staging events. Default slog.Default().
	Log *slog.Logger

	// shared is set with a SocketGroup, whose id is socketGID.
	shared    bool
	socketGID int
}

func (o *Options) complete() error {
	if o.StateDir == "" {
		return errors.New("qsdnode options: StateDir required")
	}
	abs, err := filepath.Abs(o.StateDir)
	if err != nil {
		return err
	}
	o.StateDir = abs
	if o.QemuStorageDaemon == "" {
		o.QemuStorageDaemon = "qemu-storage-daemon"
	}
	if o.StartTimeout <= 0 {
		o.StartTimeout = DefaultStartTimeout
	}
	if o.StopTimeout <= 0 {
		o.StopTimeout = DefaultStopTimeout
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	o.shared = false
	if o.SocketGroup != "" {
		gid, err := lookupGroup(o.SocketGroup)
		if err != nil {
			return fmt.Errorf("qsdnode options: SocketGroup %q: %w", o.SocketGroup, err)
		}
		o.shared, o.socketGID = true, gid
	}
	return nil
}

// lookupGroup resolves a group name or numeric id.
func lookupGroup(g string) (int, error) {
	if gid, err := strconv.Atoi(g); err == nil && gid >= 0 {
		return gid, nil
	}
	grp, err := user.LookupGroup(g)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(grp.Gid)
}

// dirMode is the mode of the state and staging directories: the group may
// only traverse them, to the sockets.
func (o *Options) dirMode() os.FileMode {
	if o.shared {
		return 0o710
	}
	return 0o700
}

// share gives path the directory or socket mode perm and, with a socket
// group, that group.
func (o *Options) share(path string, perm os.FileMode) error {
	if o.shared {
		if err := os.Chown(path, -1, o.socketGID); err != nil {
			return err
		}
	}
	return os.Chmod(path, perm)
}

// socketMode is the mode of the vhost-user-blk sockets.
func (o *Options) socketMode() os.FileMode {
	if o.shared {
		return 0o660
	}
	return 0o600
}
