// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-ceph-volumenode is the VolumeNode of one host (spec §5):
// it stages ceph-rbd volumes as vhost-user-blk sockets served by
// qemu-storage-daemon. Run it with systemd KillMode=process: its daemons
// must outlive a restart of the agent, which re-adopts them.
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
	"github.com/ectobase/ectobase-provider-ceph/pkg/qsdnode"
)

func main() { os.Exit(runMain(os.Args[1:])) }

func runMain(args []string) int {
	c, err := parseFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-ceph-volumenode [--endpoint=unix:///...] [--state-dir=DIR] [--qemu-storage-daemon=PATH] [--socket-group=GROUP] [--log-level=info]")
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
		log.Error("running the VolumeNode", "error", err)
		return 1
	}
	return 0
}

// run serves the VolumeNode until ctx ends. The daemons keep running.
func run(ctx context.Context, c *config, log *slog.Logger) error {
	c.node.Log = log
	n, err := qsdnode.New(c.node)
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
	log.Info("serving the VolumeNode", "endpoint", c.endpoint, "stateDir", c.node.StateDir)
	select {
	case <-ctx.Done():
		srv.GracefulStop()
		return nil
	case err := <-errc:
		return err
	}
}
