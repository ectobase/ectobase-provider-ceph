// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-ceph-volumeprovider is the volumeprovider of one Ceph-backed
// VolumePool: core's volumeprovider with the rbdruntime VolumeRuntime served
// in-process over a unix socket (spec §5).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"github.com/go-logr/logr"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	"github.com/ectobase/ectobase-provider-ceph/internal/probe"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	// probe [--endpoint=...] [--live]: the chart's exec probes.
	if len(args) > 0 && args[0] == "probe" {
		return probe.Run(args[1:], defaultRuntimeEndpoint, os.Stderr)
	}
	// fence list|audit|release: an operator's fence obligations.
	if len(args) > 0 && args[0] == "fence" {
		return runFence(args[1:], os.Stdout, os.Stderr)
	}
	// volume integrity|resolve-integrity: an operator's volume integrity
	// resolutions of fence incidents.
	if len(args) > 0 && args[0] == "volume" {
		return runVolume(args[1:], os.Stdout, os.Stderr)
	}
	c, err := parseFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "usage: ectobase-ceph-volumeprovider --pool=POOL --provisioner=NAME --capacity=SIZE --ceph-pool=RADOSPOOL --ceph-keyring=PATH [--ceph-conf=PATH] [--ceph-user=NAME] [--state-dir=DIR] [--runtime-endpoint=unix:///...] [--leader-elect=false]")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeprovider probe [--endpoint=RUNTIME-ENDPOINT] [--live] [--timeout=5s]")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeprovider fence list|audit|release ... (fence --help)")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeprovider volume integrity|resolve-integrity ... (volume --help)")
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&c.zap)))
	return start(ctrl.SetupSignalHandler(), c)
}

// start runs the volumeprovider with c until ctx ends, and returns the exit
// status.
func start(ctx context.Context, c *config) int {
	log := ctrl.Log.WithName("setup")
	opts := c.options
	var err error
	if opts.Config, err = restConfig(c.kubeconfig); err != nil {
		log.Error(err, "loading central's kubeconfig")
		return 1
	}
	pool, err := registeredPool(ctx, opts.Config, opts.Pool)
	if err != nil {
		log.Error(err, "checking the pool's registration")
		return 1
	}
	if pool.Spec.HostReadiness == storagev1alpha1.HostReadinessRequired {
		// It does not implement AssessHosts: its hosts' reports stay
		// unassessed, and every placement needing the pool is blocked.
		log.Error(nil, "the VolumePool requires per-host readiness (spec.hostReadiness: Required), which this provider does not report: no placement needing the pool succeeds", "pool", opts.Pool)
	}
	c.ceph.Log = slog.New(logr.ToSlogHandler(ctrl.Log.WithName("rbdruntime")))
	if c.ceph.FenceIncident, c.ceph.FenceIntegrity, err = incidentReporter(ctx, opts.Config, c.options.Pool); err != nil {
		log.Error(err, "recording events in central")
		return 1
	}
	rt, err := rbdruntime.New(c.ceph)
	if err != nil {
		log.Error(err, "connecting to Ceph", "conf", c.ceph.ConfPath, "pool", c.ceph.Pool)
		return 1
	}
	defer rt.Close()
	conn, stop, err := serveRuntime(rt, c.runtimeEndpoint)
	if err != nil {
		log.Error(err, "serving the VolumeRuntime", "endpoint", c.runtimeEndpoint)
		return 1
	}
	defer stop()
	opts.VolumeRuntime = conn

	p, err := volumeprovider.New(opts)
	if err != nil {
		log.Error(err, "creating the volumeprovider")
		return 1
	}
	if err := p.Start(ctx); err != nil {
		log.Error(err, "running the volumeprovider")
		return 1
	}
	return 0
}

// restConfig loads kubeconfig, or controller-runtime's default chain when
// it is empty.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return ctrl.GetConfig()
}
