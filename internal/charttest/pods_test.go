// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

func seccomp(t *testing.T, obj *unstructured.Unstructured) string {
	t.Helper()
	s, _, _ := unstructured.NestedString(obj.Object, "spec", "template", "spec", "securityContext", "seccompProfile", "type")
	return s
}

// requireResources requires a container's cpu and memory requests and
// memory limit.
func requireResources(t *testing.T, c map[string]any) {
	t.Helper()
	for _, f := range [][]string{{"requests", "cpu"}, {"requests", "memory"}, {"limits", "memory"}} {
		if v, _, _ := unstructured.NestedString(c, append([]string{"resources"}, f...)...); v == "" {
			t.Errorf("container %s has no resources.%s.%s", c["name"], f[0], f[1])
		}
	}
}

// requireProbes requires the container's exec probes: readiness runs
// "<binary> probe --endpoint=<endpoint>", liveness adds --live.
func requireProbes(t *testing.T, c map[string]any, binary, endpoint string) {
	t.Helper()
	for probe, want := range map[string][]string{
		"readinessProbe": {binary, "probe", "--endpoint=" + endpoint},
		"livenessProbe":  {binary, "probe", "--live", "--endpoint=" + endpoint},
	} {
		cmd, _, _ := unstructured.NestedStringSlice(c, probe, "exec", "command")
		if !slices.Equal(cmd, want) {
			t.Errorf("container %s's %s runs %v, want %v", c["name"], probe, cmd, want)
		}
	}
}

func TestVolumeproviderPod(t *testing.T) {
	objs := pool(t, "--set-json", `volumePools[0].flags.runtime-endpoint="unix:///run/ectobase/a.sock"`)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-volumeprovider-a")
	if s := seccomp(t, d); s != "RuntimeDefault" {
		t.Errorf("the volumeprovider's seccomp profile: %q, want RuntimeDefault", s)
	}
	c := charttest.Container(t, d, "volumeprovider")
	requireResources(t, c)
	requireProbes(t, c, "ectobase-ceph-volumeprovider", "unix:///run/ectobase/a.sock")
}

// The port of the metrics has a name for what scrapes them, once they are on.
func TestMetricsPort(t *testing.T) {
	ports := func(args ...string) any {
		d := charttest.Find(t, pool(t, args...), "Deployment", deployment)
		return charttest.Container(t, d, "volumeprovider")["ports"]
	}
	if got := ports(); got != nil {
		t.Errorf("by default: ports %v, want none", got)
	}
	for _, addr := range []string{":8080", "[::]:8080"} {
		got := fmt.Sprint(ports("--set-string", "volumeprovider.flags.metrics-bind-address="+addr))
		if want := "[map[containerPort:8080 name:metrics]]"; got != want {
			t.Errorf("%s: ports %s, want %s", addr, got, want)
		}
	}
}

// The volumeplugin is privileged, which runs Unconfined whatever the
// profile; the chart says so. (RuntimeDefault would also refuse the
// keyring calls a mapping makes.)
func TestVolumepluginPod(t *testing.T) {
	ds := volumeplugin(t)
	if s := seccomp(t, ds); s != "Unconfined" {
		t.Errorf("the volumeplugin's seccomp profile: %q, want Unconfined", s)
	}
	c := charttest.Container(t, ds, "volumeplugin")
	requireResources(t, c)
	requireResources(t, charttest.Container(t, ds, "modules"))
	requireProbes(t, c, "ectobase-ceph-volumeplugin", "unix:///run/ectobase/plugins/ceph-volume-plugin.sock")
}
