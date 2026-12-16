// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/ectobase/ectobase-provider-ceph/pkg/krbdnode"
)

const defaultEndpoint = "unix:///run/ectobase/ceph-volume-node.sock"

type config struct {
	endpoint string
	node     krbdnode.Options
	level    slog.Level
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
	fs := flag.NewFlagSet("ectobase-ceph-volumenode", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	fs.StringVar(&c.endpoint, "endpoint", defaultEndpoint, "Unix socket the VolumeNode listens on; the poollet's --volume-node-endpoint.")
	fs.StringVar(&c.node.StateDir, "state-dir", krbdnode.DefaultStateDir, "Node state (node.json).")
	fs.StringVar(&c.node.DeviceGroup, "device-group", "", "Group (name or id) that may open the staged /dev/rbd<N> devices: mode 0660 of that group. Empty: root's, 0600; the hypervisor must then run as root.")
	fs.DurationVar(&c.node.MapTimeout, "map-timeout", krbdnode.DefaultMapTimeout, "How long a mapping may take: the kernel client's mount_timeout and the wait for its device.")
	fs.TextVar(&c.level, "log-level", slog.LevelInfo, "Log level: debug, info, warn or error.")
	return fs, func() (*config, error) {
		if !strings.HasPrefix(c.endpoint, "unix:///") {
			return nil, fmt.Errorf("--endpoint %q: must be a unix socket, unix:///abs/path", c.endpoint)
		}
		return c, nil
	}
}
