// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/pkg/volumepoollet"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

const defaultRuntimeEndpoint = "unix:///run/ectobase/ceph-volume-runtime.sock"

// config is the parsed command line. The volumepoollet options lack
// central's config and the VolumeRuntime connection, which main builds.
type config struct {
	kubeconfig      string
	runtimeEndpoint string
	options         volumepoollet.Options
	ceph            rbdruntime.Config
	zap             zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs := flag.NewFlagSet("ectobase-ceph-volumepoollet", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	var capacity, poolLabels, reachableFrom string
	var leaderElect bool

	// Core's volumepoollet flags, as cmd/ectobase-volumepoollet names them.
	fs.StringVar(&c.kubeconfig, "kubeconfig", "", "Kubeconfig of central; empty uses the in-cluster config or $KUBECONFIG.")
	fs.StringVar(&c.options.Pool, "pool", "", "VolumePool this volumepoollet serves (required).")
	fs.StringVar(&c.options.Provisioner, "provisioner", "", "Provisioner of the VolumeClasses the pool serves (required).")
	fs.StringVar(&capacity, "capacity", "", "Total size the pool offers, e.g. 10Ti (required).")
	fs.StringVar(&poolLabels, "pool-labels", "", "Topology labels of the VolumePool, as k=v,k2=v2.")
	fs.StringVar(&reachableFrom, "reachable-from", "", "Label selector over MachinePool labels from which the pool's volumes can be attached; empty means every pool.")
	fs.DurationVar(&c.options.ResyncInterval, "resync-interval", volumepoollet.DefaultResyncInterval, "How often the endpoint is checked and the pool reported.")
	fs.DurationVar(&c.options.CallTimeout, "call-timeout", volumepoollet.DefaultCallTimeout, "How long one ERI call may take.")
	fs.BoolVar(&leaderElect, "leader-elect", true, "Enable leader election in central, so one volumepoollet per pool is active.")
	fs.StringVar(&c.options.LeaderElectionNamespace, "leader-election-namespace", volumepoollet.DefaultLeaderElectionNamespace, "Namespace of the leader-election Lease in central.")
	fs.StringVar(&c.options.MetricsBindAddress, "metrics-bind-address", "0", "Address the metrics endpoint binds to; 0 disables it.")

	// The Ceph backend.
	fs.StringVar(&c.ceph.ConfPath, "ceph-conf", "/etc/ceph/ceph.conf", "ceph.conf of the cluster.")
	fs.StringVar(&c.ceph.KeyringPath, "ceph-keyring", "", "Keyring of --ceph-user (required).")
	fs.StringVar(&c.ceph.User, "ceph-user", "admin", "cephx user the provider acts as, without \"client.\" (caps: see the README).")
	fs.StringVar(&c.ceph.Pool, "ceph-pool", "", "RADOS pool of the VolumePool's volumes, with the rbd application (required).")
	fs.StringVar(&c.ceph.StateDir, "state-dir", "/var/lib/ectobase-ceph", "Scratch space for imports: needs room for the largest qcow2 layer.")
	fs.StringVar(&c.ceph.QemuImg, "qemu-img", "qemu-img", "qemu-img binary with the rbd driver.")
	fs.DurationVar(&c.ceph.LockTimeout, "lock-timeout", rbdruntime.DefaultLockTimeout, "How long a call waits for a volume's record lock.")
	fs.Func("plain-http-registry", "A registry (host:port) reached over plain HTTP; repeatable.", func(v string) error {
		c.ceph.PlainHTTPRegistries = append(c.ceph.PlainHTTPRegistries, v)
		return nil
	})
	fs.StringVar(&c.runtimeEndpoint, "runtime-endpoint", defaultRuntimeEndpoint, "Unix socket the in-process VolumeRuntime listens on; the volumepoollet dials it.")
	c.zap.BindFlags(fs)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	if c.options.Pool == "" || c.options.Provisioner == "" || capacity == "" || c.ceph.KeyringPath == "" || c.ceph.Pool == "" {
		return nil, errors.New("--pool, --provisioner, --capacity, --ceph-keyring and --ceph-pool are required")
	}
	if !strings.HasPrefix(c.runtimeEndpoint, "unix:///") {
		return nil, fmt.Errorf("--runtime-endpoint %q: must be a unix socket, unix:///abs/path", c.runtimeEndpoint)
	}
	q, err := resource.ParseQuantity(capacity)
	if err != nil {
		return nil, fmt.Errorf("--capacity: %w", err)
	}
	c.options.Capacity = q
	c.options.DisableLeaderElection = !leaderElect
	if poolLabels != "" {
		set, err := labels.ConvertSelectorToLabelsMap(poolLabels)
		if err != nil {
			return nil, fmt.Errorf("--pool-labels: %w", err)
		}
		c.options.Labels = set
	}
	if reachableFrom != "" {
		sel, err := metav1.ParseToLabelSelector(reachableFrom)
		if err != nil {
			return nil, fmt.Errorf("--reachable-from: %w", err)
		}
		c.options.ReachableFrom = sel
	}
	return c, nil
}
