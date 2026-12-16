// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package charttest reads the flag values of a Helm chart, for the tests
// that hold a chart's flags to its binary's.
package charttest

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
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

// Args returns a chart component's flags as the chart's flags template
// renders them, sorted by name: a list repeats its flag, an empty string
// or list is left out, a number is an integer.
func Args(t testing.TB, values, component string) []string {
	t.Helper()
	flags := Flags(t, values, component)
	var args []string
	for _, name := range slices.Sorted(maps.Keys(flags)) {
		switch x := flags[name].(type) {
		case nil:
		case []any:
			for _, e := range x {
				args = append(args, fmt.Sprintf("--%s=%v", name, e))
			}
		case string:
			if x != "" {
				args = append(args, "--"+name+"="+x)
			}
		case float64:
			args = append(args, "--"+name+"="+strconv.FormatFloat(x, 'f', -1, 64))
		default:
			args = append(args, fmt.Sprintf("--%s=%v", name, x))
		}
	}
	return args
}
