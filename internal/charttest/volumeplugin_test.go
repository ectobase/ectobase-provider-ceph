// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"os/exec"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/krbdplugin"
)

const chart = "../../deploy/helm/ectobase-provider-ceph"

func volumeplugin(t *testing.T, args ...string) *unstructured.Unstructured {
	t.Helper()
	args = append([]string{"--set", "volumeplugin.enabled=true", "--set-json", hosts}, args...)
	return charttest.Find(t, charttest.Render(t, chart, args...), "Deployment", charttest.Release+"-volumeplugin-h1")
}

const hosts = `volumeplugin.hosts=[{"name":"h1","node":"n1"},{"name":"h2","node":"n2"}]`

// Each host has a Deployment of its own, on its node, with its own certificate,
// and its state on a path of the host's disk.
func TestVolumepluginPerHost(t *testing.T) {
	objs := charttest.Render(t, chart, "--set", "volumeplugin.enabled=true", "--set-json", hosts, "--set", "volumeplugin.nodeSelector.a=b")
	for host, node := range map[string]string{"h1": "n1", "h2": "n2"} {
		d := charttest.Find(t, objs, "Deployment", charttest.Release+"-volumeplugin-"+host)
		if s, _, _ := unstructured.NestedString(d.Object, "spec", "strategy", "type"); s != "Recreate" {
			t.Errorf("strategy %q of %s, want Recreate: two plugins would write one state", s, host)
		}
		if sel, _, _ := unstructured.NestedStringMap(d.Object, "spec", "template", "spec", "nodeSelector"); sel["kubernetes.io/hostname"] != node || sel["a"] != "b" {
			t.Errorf("node selector %v of %s", sel, host)
		}
		match, _, _ := unstructured.NestedStringMap(d.Object, "spec", "selector", "matchLabels")
		labels, _, _ := unstructured.NestedStringMap(d.Object, "spec", "template", "metadata", "labels")
		if match["ectobase.dev/volumeplugin-host"] != host || labels["ectobase.dev/volumeplugin-host"] != host {
			t.Errorf("%s selects %v of %v", host, match, labels)
		}
		c := charttest.Container(t, d, "volumeplugin")
		if s, _, _ := unstructured.NestedString(volume(t, d, "cert"), "secret", "secretName"); s != "ectobase-volumeplugin-"+host || mount(c, "cert")["mountPath"] != "/etc/ectobase/volumeplugin" {
			t.Errorf("%s's certificate is of Secret %q, mounted %v", host, s, mount(c, "cert"))
		}
		if optional, _, _ := unstructured.NestedBool(volume(t, d, "cert"), "secret", "optional"); !optional {
			t.Errorf("without the Secret of %s's certificate the pod waits, and the plugin cannot say what is missing", host)
		}
		const state = "/var/lib/ectobase/ceph-volumeplugin"
		if p := hostPath(t, volume(t, d, "state")); p != state || mount(c, "state")["mountPath"] != state {
			t.Errorf("%s's state is on %q, mounted %v", host, p, mount(c, "state"))
		}
		// The host's /run: the mark that the plugin began in this boot outlives the
		// container, and dies with the boot.
		if p := hostPath(t, volume(t, d, "run")); p != "/run/ectobase" || mount(c, "run")["mountPath"] != p {
			t.Errorf("%s's mark of the boot is on %q, mounted %v", host, p, mount(c, "run"))
		}
		// Where the plugin puts its udev rule. Not all of /run, and also on a host
		// without udev, where the directory is missing.
		if p, m := hostPath(t, volume(t, d, "udev")), mount(c, "udev"); p != krbdplugin.UdevDir || m["mountPath"] != p || m["readOnly"] == true {
			t.Errorf("%s's udev is on %q, mounted %v", host, p, m)
		}
		if typ, _, _ := unstructured.NestedString(volume(t, d, "udev"), "hostPath", "type"); typ != "DirectoryOrCreate" {
			t.Errorf("%s's udev is of type %q: the pod would not start on a host without udev", host, typ)
		}
		args := charttest.ContainerArgs(t, d, "volumeplugin")
		for _, a := range []string{"--state-dir=" + state, "--cert-file=/etc/ectobase/volumeplugin/tls.crt", "--key-file=/etc/ectobase/volumeplugin/tls.key"} {
			if !slices.Contains(args, a) {
				t.Errorf("%s's args %q lack %s", host, args, a)
			}
		}
	}
	for _, o := range charttest.Render(t, chart) {
		if strings.Contains(o.GetName(), "volumeplugin") {
			t.Errorf("without volumeplugin.enabled the render has %s %s", o.GetKind(), o.GetName())
		}
	}
	for what, set := range map[string]string{
		"volumeplugin.hosts is required":             `volumeplugin.hosts=[]`,
		"volumeplugin.hosts[].node is required":      `volumeplugin.hosts=[{"name":"h1"}]`,
		"two of volumeplugin.hosts have the node n1": `volumeplugin.hosts=[{"name":"h1","node":"n1"},{"name":"h2","node":"n1"}]`,
		"volumeplugin.flags.state-dir is required":   `volumeplugin={"enabled":true,"hosts":[{"name":"h1","node":"n1"}],"flags":{"state-dir":""}}`,
		"two of volumeplugin.hosts have the name h1": `volumeplugin.hosts=[{"name":"h1","node":"n1"},{"name":"h1","node":"n2"}]`,
	} {
		out, err := exec.Command("helm", "template", "x", chart, "--set", "volumeplugin.enabled=true", "--set-json", set).CombinedOutput()
		if err == nil || !strings.Contains(string(out), what) {
			t.Errorf("%s: %v, %s; want %q", set, err, out, what)
		}
	}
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
