// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/ectobase/ectobase-provider-ceph/internal/flaghelp"
	"github.com/ectobase/ectobase-provider-ceph/pkg/krbdplugin"
)

const defaultEndpoint = "unix:///run/ectobase/plugins/ceph-volume-plugin.sock"

type config struct {
	endpoint string
	node     krbdplugin.Options
	level    slog.Level
	// udevDir is krbdplugin.UdevDir; tests replace it.
	udevDir string
}

func parseFlags(args []string) (*config, error) {
	fs, finish := newFlagSet()
	if err := flaghelp.Parse(fs, args); err != nil {
		return nil, err
	}
	return finish()
}

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns the config.
func newFlagSet() (*flag.FlagSet, func() (*config, error)) {
	fs := flag.NewFlagSet("ectobase-ceph-volumeplugin", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{udevDir: krbdplugin.UdevDir}
	fs.StringVar(&c.endpoint, "endpoint", defaultEndpoint, "Unix socket the VolumePlugin listens on, in the directory that the computelet's --plugin-dir names.")
	fs.StringVar(&c.node.StateDir, "state-dir", krbdplugin.DefaultStateDir, "Directory of the plugin's record of what is and was staged since the host started.")
	fs.StringVar(&c.node.CertFile, "cert-file", "", "PEM certificate of this host's volume plugin, issued by the cell's CA (core's cell volumeplugin certificate): it signs what the host says when it lets go of a volume, without which the volume is free only after a Fence. It is read at every use (required).")
	fs.StringVar(&c.node.KeyFile, "key-file", "", "PEM private key of --cert-file (required).")
	fs.StringVar(&c.node.DeviceGroup, "device-group", "", "Group (name or id) that may open the staged devices (/dev/mapper/ectobase-<attachment>): mode 0660 of that group. Empty: root's, 0600; the hypervisor must then run as root.")
	fs.DurationVar(&c.node.MapTimeout, "map-timeout", krbdplugin.DefaultMapTimeout, "How long a mapping may take: the kernel client's mount_timeout and the wait for its device.")
	fs.TextVar(&c.level, "log-level", slog.LevelInfo, "Log level: debug, info, warn or error.")
	return fs, func() (*config, error) {
		if !strings.HasPrefix(c.endpoint, "unix:///") {
			return nil, fmt.Errorf("--endpoint %q: must be a unix socket, unix:///abs/path", c.endpoint)
		}
		if c.node.CertFile == "" || c.node.KeyFile == "" {
			return nil, errors.New("--cert-file and --key-file are required: the host signs with them that it let go of a volume")
		}
		return c, nil
	}
}
