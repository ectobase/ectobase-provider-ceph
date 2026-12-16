// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package charttest renders the Helm chart with helm template and reads its
// values, for the tests of the chart and those that hold its flags to the
// binaries'.
package charttest

import (
	"flag"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// Flags returns a chart component's flags value (values.yaml's
// <component>.flags), by flag name.
func Flags(t testing.TB, values, component string) map[string]any {
	t.Helper()
	b, err := os.ReadFile(values)
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err := yaml.Unmarshal(b, &v); err != nil {
		t.Fatalf("%s: %v", values, err)
	}
	c, ok := v[component].(map[string]any)
	if !ok {
		t.Fatalf("%s has no %s", values, component)
	}
	flags, ok := c["flags"].(map[string]any)
	if !ok {
		t.Fatalf("%s has no %s.flags", values, component)
	}
	return flags
}

// FlagsAreTheDefaults requires that a component's rendered args, passed to
// its binary's parse, give what parse gives for the flags the template sets
// from other values (templateSet, by name) alone: every other flag the chart
// renders is a flag of the binary, at its default.
func FlagsAreTheDefaults[C any](t testing.TB, args []string, parse func([]string) (C, error), templateSet ...string) {
	t.Helper()
	if len(args) == 0 {
		t.Fatal("the chart renders no args")
	}
	var set []string
	for _, a := range args {
		name, _, _ := strings.Cut(strings.TrimPrefix(a, "--"), "=")
		if slices.Contains(templateSet, name) {
			set = append(set, a)
		}
	}
	want, err := parse(set)
	if err != nil {
		t.Fatalf("the template's own flags %v: %v", set, err)
	}
	got, err := parse(args)
	if err != nil {
		t.Fatalf("the chart's flags %v: %v", args, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the chart's flags %v give\n%+v\nwant the defaults\n%+v", args, got, want)
	}
}

// EveryFlagIsAValue requires a value in flags (the component's flags
// value) for every flag of fs but controller-runtime's zap-* logging flags
// (extraArgs) and those the template sets from other values (templateSet).
func EveryFlagIsAValue(t testing.TB, fs *flag.FlagSet, flags map[string]any, templateSet ...string) {
	t.Helper()
	fs.VisitAll(func(f *flag.Flag) {
		if strings.HasPrefix(f.Name, "zap-") || slices.Contains(templateSet, f.Name) {
			return
		}
		if _, ok := flags[f.Name]; !ok {
			t.Errorf("--%s has no value in the chart's flags", f.Name)
		}
	})
}
