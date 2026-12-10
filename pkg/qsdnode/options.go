// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"errors"
	"log/slog"
	"path/filepath"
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
	// StateDir holds node.json and the stagings. Required; created 0700.
	StateDir string
	// QemuStorageDaemon is the qemu-storage-daemon binary, built with the
	// rbd driver. Default "qemu-storage-daemon" from PATH.
	QemuStorageDaemon string
	// StartTimeout: see DefaultStartTimeout.
	StartTimeout time.Duration
	// StopTimeout: see DefaultStopTimeout.
	StopTimeout time.Duration
	// Log receives staging events. Default slog.Default().
	Log *slog.Logger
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
	return nil
}
