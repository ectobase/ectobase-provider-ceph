// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/ectobase/ectobase-provider-ceph/pkg/qsdnode"
)

const defaultEndpoint = "unix:///run/ectobase/ceph-volume-node.sock"

type config struct {
	endpoint string
	node     qsdnode.Options
	level    slog.Level
}

func parseFlags(args []string) (*config, error) {
	fs := flag.NewFlagSet("ectobase-ceph-volumenode", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	fs.StringVar(&c.endpoint, "endpoint", defaultEndpoint, "Unix socket the VolumeNode listens on; the poollet's --volume-node-endpoint.")
	fs.StringVar(&c.node.StateDir, "state-dir", qsdnode.DefaultStateDir, "Node state and stagings; keep it short: socket paths are limited to 107 bytes.")
	fs.StringVar(&c.node.QemuStorageDaemon, "qemu-storage-daemon", "qemu-storage-daemon", "qemu-storage-daemon binary with the rbd driver.")
	fs.StringVar(&c.node.SocketGroup, "socket-group", "", "Group (name or id) that may open the vhost-user-blk sockets: directories 0710, sockets 0660 of that group. Empty: the hypervisor must run as this agent's user.")
	fs.DurationVar(&c.node.StartTimeout, "start-timeout", qsdnode.DefaultStartTimeout, "How long a daemon may take to serve its socket.")
	fs.DurationVar(&c.node.StopTimeout, "stop-timeout", qsdnode.DefaultStopTimeout, "How long a daemon gets after SIGTERM before SIGKILL.")
	fs.TextVar(&c.level, "log-level", slog.LevelInfo, "Log level: debug, info, warn or error.")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(c.endpoint, "unix:///") {
		return nil, fmt.Errorf("--endpoint %q: must be a unix socket, unix:///abs/path", c.endpoint)
	}
	return c, nil
}
