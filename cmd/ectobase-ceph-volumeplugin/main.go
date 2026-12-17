// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-ceph-volumeplugin is the VolumePlugin of one host (spec §5):
// it stages ceph-rbd volumes as kernel RBD (krbd) block devices (spec §11).
// It needs root (CAP_SYS_ADMIN) to map. The mappings are the kernel's and
// outlive the agent, which re-adopts them when it starts.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase-provider-ceph/internal/ctlsock"
	"github.com/ectobase/ectobase-provider-ceph/internal/probe"
	"github.com/ectobase/ectobase-provider-ceph/pkg/krbdplugin"
)

func main() { os.Exit(runMain(os.Args[1:])) }

func runMain(args []string) int {
	// probe [--endpoint=...] [--live]: the chart's exec probes.
	if len(args) > 0 && args[0] == "probe" {
		return probe.Run(args[1:], defaultEndpoint, os.Stderr)
	}
	c, err := parseFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-ceph-volumeplugin [--endpoint=unix:///...] [--state-dir=DIR] [--device-group=GROUP] [--map-timeout=30s] [--log-level=info]")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeplugin probe [--endpoint=unix:///...] [--live] [--timeout=5s]")
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: c.level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, c, log); err != nil {
		log.Error("running the VolumePlugin", "error", err)
		return 1
	}
	return 0
}

// run serves the VolumePlugin until ctx ends. The mappings stay.
func run(ctx context.Context, c *config, log *slog.Logger) error {
	c.node.Log = log
	n, err := krbdplugin.New(c.node)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(strings.TrimPrefix(c.endpoint, "unix://")), 0o755); err != nil {
		return err
	}
	lis, err := ctlsock.Listen(c.endpoint)
	if err != nil {
		return err
	}
	srv := grpc.NewServer()
	n.Register(srv)
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(lis) }()
	log.Info("serving the VolumePlugin", "endpoint", c.endpoint, "stateDir", c.node.StateDir)
	select {
	case <-ctx.Done():
		srv.GracefulStop()
		return nil
	case err := <-errc:
		return err
	}
}
