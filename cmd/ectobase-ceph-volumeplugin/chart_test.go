// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

const chart = "../../deploy/helm/ectobase-provider-ceph"

// The chart renders the binary's flags at their defaults, and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart)
	ds := charttest.Find(t, objs, "DaemonSet", charttest.Release+"-volumeplugin")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, ds, "volumeplugin"), parseFlags)
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "volumeplugin"))
}
