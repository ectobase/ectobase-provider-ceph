// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

const chart = "../../deploy/helm/ectobase-provider-ceph"

// The chart renders the binary's flags at their defaults (the certificate
// aside, whose paths the template sets), and has a value
// for each of them.
func TestChartFlags(t *testing.T) {
	objs := charttest.Render(t, chart, "--set", "volumeplugin.enabled=true", "--set-json", `volumeplugin.hosts=[{"name":"h1","node":"n1"}]`)
	ds := charttest.Find(t, objs, "Deployment", charttest.Release+"-volumeplugin-h1")
	charttest.FlagsAreTheDefaults(t, charttest.ContainerArgs(t, ds, "volumeplugin"), parseFlags, "cert-file", "key-file")
	fs, _ := newFlagSet()
	charttest.EveryFlagIsAValue(t, fs, charttest.Flags(t, chart+"/values.yaml", "volumeplugin"), "cert-file", "key-file")
}
