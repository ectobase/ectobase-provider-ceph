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
	"time"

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
	if len(args) > 0 && args[0] == "state" {
		return runState(args[1:])
	}
	c, err := parseFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-ceph-volumeplugin [--endpoint=unix:///...] [--state-dir=DIR] [--cert-file=FILE --key-file=FILE] [--device-group=GROUP] [--map-timeout=30s] [--log-level=info]")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeplugin probe [--endpoint=unix:///...] [--live] [--timeout=5s]")
		fmt.Fprintln(os.Stderr, stateUsage)
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: c.level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := krbdplugin.CheckStateDir(c.node.StateDir); err != nil {
		log.Error("checking --state-dir", "error", err)
		return 1
	}
	if err := run(ctx, c, log); err != nil {
		log.Error("running the VolumePlugin", "error", err)
		return 1
	}
	return 0
}

const stateUsage = "       ectobase-ceph-volumeplugin state init [--state-dir=DIR]"

// runState runs `state init`, the word that this host is new. Never run it by
// itself at a start: a host that lost its state looks new.
func runState(args []string) int {
	fs := flag.NewFlagSet("state init", flag.ContinueOnError)
	dir := fs.String("state-dir", krbdplugin.DefaultStateDir, "The plugin's --state-dir.")
	if len(args) == 0 || args[0] != "init" || fs.Parse(args[1:]) != nil || fs.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "usage:\n"+stateUsage)
		return 2
	}
	err := krbdplugin.CheckStateDir(*dir)
	if err == nil {
		err = krbdplugin.InitState(*dir)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "state init:", err)
		return 1
	}
	return 0
}

// lockState waits until no other plugin has the state directory: one that is
// told to stop while it waits for the kernel ends only after it.
func lockState(ctx context.Context, dir string, log *slog.Logger) (unlock func(), err error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	for waited := false; ; waited = true {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() { _ = f.Close() }, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = f.Close()
			return nil, fmt.Errorf("locking %s: %w", f.Name(), err)
		}
		if !waited {
			log.Warn("another plugin has the state directory: waiting for its end", "stateDir", dir)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// run serves the VolumePlugin until ctx ends. The mappings stay.
func run(ctx context.Context, c *config, log *slog.Logger) error {
	c.node.Log = log
	unlock, err := lockState(ctx, c.node.StateDir, log)
	if err != nil {
		return err
	}
	defer unlock()
	if c.node.CertFile == "" {
		log.Warn("no --cert-file: the host signs no release of a volume")
	}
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
