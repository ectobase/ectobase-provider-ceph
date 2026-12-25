// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

const chart = "../../deploy/helm/ectobase-provider-ceph"

// The chart renders the binary's flags at their defaults (the required
// ones aside, and the Secrets' paths the template sets), and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "--set-json",
		`volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p","provisioner":"x","capacity":"1Gi","ceph-pool":"rbd"}}]`)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-volumeprovider-a")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, d, "volumeprovider"), parseFlags,
		"pool", "provisioner", "capacity", "ceph-pool", "ceph-conf", "ceph-keyring", "cell-certificate-dir", "known-cells", "known-cells-configmap")
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "volumeprovider"), "ceph-conf", "ceph-keyring",
		"cell-certificate-dir", "known-cells", "known-cells-configmap")
}
