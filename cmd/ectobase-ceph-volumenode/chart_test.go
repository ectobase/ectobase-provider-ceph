// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"reflect"
	"testing"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

// The chart's volumenode.flags are this binary's flags, at its defaults (the
// required ones aside): passing them changes nothing.
func TestChartFlagsAreTheDefaults(t *testing.T) {
	required := []string{}
	args := charttest.Args(t, "../../deploy/helm/ectobase-provider-ceph/values.yaml", "volumenode")
	if len(args) == 0 {
		t.Fatal("the chart has no volumenode.flags")
	}
	want, err := parseFlags(required)
	if err != nil {
		t.Fatal(err)
	}
	got, err := parseFlags(append(args, required...))
	if err != nil {
		t.Fatalf("the chart's flags %v: %v", args, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the chart's flags %v give\n%+v\nwant the defaults\n%+v", args, got, want)
	}
}
