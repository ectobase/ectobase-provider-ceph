// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Command ectobase-ceph-volumeprovider is the volumeprovider of one Ceph-backed
// VolumePool: core's volumeprovider with the rbdruntime VolumeRuntime served
// in-process over a unix socket (spec §5).
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/pkg/providercell"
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
	// register: the provider's identity on its VolumePool.
	if len(args) > 0 && args[0] == "register" {
		return runRegister(args[1:], os.Stdout, os.Stderr)
	}
	// fence: an operator's fence obligations and incidents.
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
		fmt.Fprintln(os.Stderr, "usage: ectobase-ceph-volumeprovider --pool=POOL --provisioner=NAME --capacity=SIZE --ceph-pool=RADOSPOOL --ceph-keyring=PATH --cell-certificate-dir=DIR --known-cells=DIR --known-cells-configmap=NS/NAME [--ceph-conf=PATH] [--ceph-user=NAME] [--state-dir=DIR] [--runtime-endpoint=unix:///...] [--leader-elect=false]")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeprovider probe [--endpoint=RUNTIME-ENDPOINT] [--live] [--timeout=5s]")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeprovider register --pool=POOL --service-account=NAME [--kubeconfig=PATH]")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeprovider fence list|audit|incidents|release|acknowledge|reestablish-record ... (fence --help)")
		fmt.Fprintln(os.Stderr, "       ectobase-ceph-volumeprovider volume integrity|resolve-integrity ... (volume --help)")
		fmt.Fprintln(os.Stderr, err)
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&c.zap)))
	return start(ctrl.SetupSignalHandler(), c)
}

// registrationRetry is how often the pool's registration is checked again.
const registrationRetry = 30 * time.Second

// start runs the volumeprovider with c until ctx ends, and returns the exit
// status.
func start(ctx context.Context, c *config) int {
	log := ctrl.Log.WithName("setup")
	// Every new connection to a cell reads it again. One that is missing at the start
	// was forgotten, or is not issued yet: say so, instead of serving no cell.
	_, err := tls.LoadX509KeyPair(filepath.Join(c.cells.CertificateDir, "tls.crt"), filepath.Join(c.cells.CertificateDir, "tls.key"))
	if err != nil {
		log.Error(err, "the certificate with which the provider reaches the cells (--cell-certificate-dir)")
		return 1
	}
	c.findCells()
	opts := c.options
	if opts.Config, err = restConfig(c.kubeconfig); err != nil {
		log.Error(err, "loading central's kubeconfig")
		return 1
	}
	registered := func() error {
		_, err := registeredPool(ctx, opts.Config, opts.Pool)
		return err
	}
	// The cells are served whatever central says, or while it says nothing:
	// it refuses what a provider without a registration writes there.
	go func() {
		for err := registered(); err != nil && ctx.Err() == nil; err = registered() {
			log.Error(err, "checking the pool's registration in central; the cells are served all the same", "retryAfter", registrationRetry)
			select {
			case <-ctx.Done():
			case <-time.After(registrationRetry):
			}
		}
	}()
	fenceObligationLimit.Set(float64(c.ceph.FenceObligationLimit))
	c.ceph.Log = slog.New(logr.ToSlogHandler(ctrl.Log.WithName("rbdruntime")))
	if c.ceph.FenceIncident, c.ceph.FenceIntegrity, err = incidentReporter(ctx, opts.Config, c.options.Pool); err != nil {
		log.Error(err, "recording events in central")
		return 1
	}
	c.ceph.BlocksHeld = setHeld
	// It does not wait for Ceph: the probes and the cells are served at once.
	rt, err := rbdruntime.Open(c.ceph)
	if err != nil {
		log.Error(err, "setting up the VolumeRuntime")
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

// findCells sets up what finds the cells through central. The CAs that their hosts'
// release statements are checked with are theirs too.
func (c *config) findCells() {
	cells := providercell.New(c.cells)
	c.options.Cells = cells
	c.ceph.CellCA = func(uid string) (*x509.CertPool, error) { return cells.Roots(types.UID(uid)) }
}

// restConfig loads kubeconfig, or controller-runtime's default chain when
// it is empty.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return ctrl.GetConfig()
}
