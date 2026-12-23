// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

const chart = "../../deploy/helm/ectobase-provider-ceph"

func volumeplugin(t *testing.T, args ...string) *unstructured.Unstructured {
	t.Helper()
	return charttest.Find(t, charttest.Render(t, chart, args...), "DaemonSet", charttest.Release+"-volumeplugin")
}

// volume returns a pod's volume by name, or nil.
func volume(t *testing.T, obj *unstructured.Unstructured, name string) map[string]any {
	t.Helper()
	vs, _, _ := unstructured.NestedSlice(obj.Object, "spec", "template", "spec", "volumes")
	for _, v := range vs {
		if m := v.(map[string]any); m["name"] == name {
			return m
		}
	}
	return nil
}

// mount returns a container's volume mount by volume name, or nil.
func mount(c map[string]any, name string) map[string]any {
	ms, _ := c["volumeMounts"].([]any)
	for _, m := range ms {
		if m := m.(map[string]any); m["name"] == name {
			return m
		}
	}
	return nil
}

func hostPath(t *testing.T, v map[string]any) string {
	t.Helper()
	p, _, _ := unstructured.NestedString(v, "hostPath", "path")
	return p
}

// By default an init container loads rbd with the host's /lib/modules,
// read-only; the VolumePlugin itself needs no modules.
func TestVolumepluginLoadsModules(t *testing.T) {
	ds := volumeplugin(t)
	init := charttest.Container(t, ds, "modules")
	if v := volume(t, ds, "modules"); v == nil || hostPath(t, v) != "/lib/modules" {
		t.Fatalf("the modules volume: %v, want the host's /lib/modules", v)
	}
	if m := mount(init, "modules"); m == nil || m["mountPath"] != "/lib/modules" || m["readOnly"] != true {
		t.Fatalf("the init container's modules mount: %v", m)
	}
	if v := volume(t, ds, "nix-store"); v != nil {
		t.Fatalf("a nix-store volume by default: %v", v)
	}
	if m := mount(charttest.Container(t, ds, "volumeplugin"), "modules"); m != nil {
		t.Fatalf("the volumeplugin mounts the modules: %v", m)
	}
	cmd := strings.Join(strs(init["command"]), " ")
	if !strings.Contains(cmd, "/sys/module/") || !strings.Contains(cmd, "modprobe") {
		t.Fatalf("the init container's command %q does not skip a loaded module", cmd)
	}
}

// volumeplugin.loadModules=false drops the init container and its volume:
// the host loads rbd (NixOS: boot.kernelModules).
func TestVolumepluginLoadModulesOff(t *testing.T) {
	ds := volumeplugin(t, "--set", "volumeplugin.loadModules=false")
	if inits, ok, _ := unstructured.NestedSlice(ds.Object, "spec", "template", "spec", "initContainers"); ok {
		t.Fatalf("init containers: %v", inits)
	}
	if v := volume(t, ds, "modules"); v != nil {
		t.Fatalf("the modules volume: %v", v)
	}
}

// On NixOS the modules are under /run/booted-system/kernel-modules, as
// symlinks into /nix/store, which volumeplugin.hostNixStore mounts too, in
// the init container only.
func TestVolumepluginNixOSModules(t *testing.T) {
	ds := volumeplugin(t, "--set", "volumeplugin.modulesPath=/run/booted-system/kernel-modules/lib/modules",
		"--set", "volumeplugin.hostNixStore=true")
	if v := volume(t, ds, "modules"); v == nil || hostPath(t, v) != "/run/booted-system/kernel-modules/lib/modules" {
		t.Fatalf("the modules volume: %v", v)
	}
	if v := volume(t, ds, "nix-store"); v == nil || hostPath(t, v) != "/nix/store" {
		t.Fatalf("the nix-store volume: %v", v)
	}
	if m := mount(charttest.Container(t, ds, "modules"), "nix-store"); m == nil || m["mountPath"] != "/nix/store" || m["readOnly"] != true {
		t.Fatalf("the init container's nix-store mount: %v", m)
	}
	if m := mount(charttest.Container(t, ds, "volumeplugin"), "nix-store"); m != nil {
		t.Fatalf("the volumeplugin mounts the host's /nix/store: %v", m)
	}
}

func strs(v any) []string {
	var s []string
	list, _ := v.([]any)
	for _, x := range list {
		s = append(s, x.(string))
	}
	return s
}
