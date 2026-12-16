// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

// Release and Namespace are the release name and namespace Render renders
// with.
const (
	Release   = "ectobase-provider-ceph"
	Namespace = "ectobase-system"
)

// helm runs helm template on chart with args (values files, --set flags).
func helm(t testing.TB, chart string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Fatal("helm is not on PATH: run the tests in the dev shell (nix develop)")
	}
	cmd := exec.Command("helm", append([]string{"template", Release, chart, "--namespace", Namespace}, args...)...)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err = cmd.Run()
	return out.String(), errOut.String(), err
}

// Render renders chart with helm template and args and returns its
// objects, in order; a failed render fails the test.
func Render(t testing.TB, chart string, args ...string) []*unstructured.Unstructured {
	t.Helper()
	out, errOut, err := helm(t, chart, args...)
	if err != nil {
		t.Fatalf("helm template %s %v: %v\n%s", chart, args, err, errOut)
	}
	var objs []*unstructured.Unstructured
	dec := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(out), 4096)
	for {
		var m map[string]any
		if err := dec.Decode(&m); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("helm template %s %v: %v", chart, args, err)
		}
		if m != nil {
			objs = append(objs, &unstructured.Unstructured{Object: m})
		}
	}
	return objs
}

// RenderError renders chart with args, requires the render to fail and
// returns helm's error output.
func RenderError(t testing.TB, chart string, args ...string) string {
	t.Helper()
	_, errOut, err := helm(t, chart, args...)
	if err == nil {
		t.Fatalf("helm template %s %v succeeded, want it to fail", chart, args)
	}
	return errOut
}

// Find returns the object of kind and name, failing the test if there is
// none.
func Find(t testing.TB, objs []*unstructured.Unstructured, kind, name string) *unstructured.Unstructured {
	t.Helper()
	for _, o := range objs {
		if o.GetKind() == kind && o.GetName() == name {
			return o
		}
	}
	t.Fatalf("the render has no %s %s", kind, name)
	return nil
}

// Container returns a workload's container (or init container) by name.
func Container(t testing.TB, obj *unstructured.Unstructured, name string) map[string]any {
	t.Helper()
	for _, field := range []string{"containers", "initContainers"} {
		cs, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", field)
		for _, c := range cs {
			if m, ok := c.(map[string]any); ok && m["name"] == name {
				return m
			}
		}
	}
	t.Fatalf("%s %s has no container %s", obj.GetKind(), obj.GetName(), name)
	return nil
}

// ContainerArgs returns a workload's container's args.
func ContainerArgs(t testing.TB, obj *unstructured.Unstructured, container string) []string {
	t.Helper()
	args, _, err := unstructured.NestedStringSlice(Container(t, obj, container), "args")
	if err != nil {
		t.Fatalf("%s %s container %s: %v", obj.GetKind(), obj.GetName(), container, err)
	}
	return args
}
