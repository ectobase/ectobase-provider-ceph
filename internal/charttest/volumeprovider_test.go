// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

// pool renders one VolumePool, and args.
func pool(t *testing.T, args ...string) []*unstructured.Unstructured {
	t.Helper()
	return charttest.Render(t, chart, append([]string{"--set-json",
		`volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p","provisioner":"x","capacity":"1Gi","ceph-pool":"rbd"}}]`}, args...)...)
}

// serviceAccount is the identity of pool "a"'s volumeprovider, in the
// providers' namespace whatever the release's.
const serviceAccount, providerNamespace = charttest.Release + "-volumeprovider-a", "ectobase-providers"

func rules(t *testing.T, role *unstructured.Unstructured) []map[string]any {
	t.Helper()
	rs, _, err := unstructured.NestedSlice(role.Object, "rules")
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for _, r := range rs {
		out = append(out, r.(map[string]any))
	}
	return out
}

// grants reports whether rules grant verb on group/resource.
func grants(rules []map[string]any, group, resource, verb string) bool {
	for _, r := range rules {
		groups, resources, verbs := strs(r["apiGroups"]), strs(r["resources"]), strs(r["verbs"])
		if (slices.Contains(groups, group) || slices.Contains(groups, "*")) &&
			(slices.Contains(resources, resource) || slices.Contains(resources, "*")) &&
			(slices.Contains(verbs, verb) || slices.Contains(verbs, "*")) {
			return true
		}
	}
	return false
}

// bound returns the roles bound to the volumeprovider's ServiceAccount: the
// ClusterRoles of ClusterRoleBindings by name, and of RoleBindings by
// "<namespace>/<name>".
func bound(t *testing.T, objs []*unstructured.Unstructured) (cluster []string, namespaced []string) {
	t.Helper()
	for _, o := range objs {
		if o.GetKind() != "ClusterRoleBinding" && o.GetKind() != "RoleBinding" {
			continue
		}
		subjects, _, _ := unstructured.NestedSlice(o.Object, "subjects")
		if !slices.ContainsFunc(subjects, func(s any) bool {
			m := s.(map[string]any)
			return m["kind"] == "ServiceAccount" && m["name"] == serviceAccount && m["namespace"] == providerNamespace
		}) {
			continue
		}
		kind, _, _ := unstructured.NestedString(o.Object, "roleRef", "kind")
		name, _, _ := unstructured.NestedString(o.Object, "roleRef", "name")
		if kind != "ClusterRole" {
			t.Fatalf("%s %s binds a %s", o.GetKind(), o.GetName(), kind)
		}
		if o.GetKind() == "ClusterRoleBinding" {
			cluster = append(cluster, name)
		} else {
			namespaced = append(namespaced, o.GetNamespace()+"/"+name)
		}
	}
	return cluster, namespaced
}

// secretScopes returns where the volumeprovider may get Secrets: "*" for
// every namespace, else the namespaces.
func secretScopes(t *testing.T, objs []*unstructured.Unstructured) []string {
	t.Helper()
	cluster, namespaced := bound(t, objs)
	var out []string
	for _, name := range cluster {
		if grants(rules(t, charttest.Find(t, objs, "ClusterRole", name)), "", "secrets", "get") {
			out = append(out, "*")
		}
	}
	for _, b := range namespaced {
		ns, name, _ := strings.Cut(b, "/")
		if grants(rules(t, charttest.Find(t, objs, "ClusterRole", name)), "", "secrets", "get") {
			out = append(out, ns)
		}
	}
	slices.Sort(out)
	return out
}

// By default the volumeprovider reads no Secret: a sourced Volume's pull
// Secret is read in its namespace only where volumeprovider.secretNamespaces
// lists it.
func TestVolumeproviderReadsNoSecretsByDefault(t *testing.T) {
	if got := secretScopes(t, pool(t)); len(got) != 0 {
		t.Fatalf("the volumeprovider may get Secrets in %v, want nowhere", got)
	}
}

func TestVolumeproviderReadsSecretsInTheListedNamespaces(t *testing.T) {
	got := secretScopes(t, pool(t, "--set-json", `volumeprovider.secretNamespaces=["tenant-a","tenant-b"]`))
	if want := []string{"tenant-a", "tenant-b"}; !slices.Equal(got, want) {
		t.Fatalf("the volumeprovider may get Secrets in %v, want %v", got, want)
	}
}

func TestVolumeproviderSecretAccessCluster(t *testing.T) {
	got := secretScopes(t, pool(t, "--set", "volumeprovider.secretAccess=cluster"))
	if want := []string{"*"}; !slices.Equal(got, want) {
		t.Fatalf("the volumeprovider may get Secrets in %v, want %v", got, want)
	}
}

func TestVolumeproviderSecretAccessNone(t *testing.T) {
	got := secretScopes(t, pool(t, "--set", "volumeprovider.secretAccess=none",
		"--set-json", `volumeprovider.secretNamespaces=["tenant-a"]`))
	if len(got) != 0 {
		t.Fatalf("the volumeprovider may get Secrets in %v, want nowhere", got)
	}
}

func TestVolumeproviderSecretAccessInvalid(t *testing.T) {
	out := charttest.RenderError(t, chart, "--set-json",
		`volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k"}]`, "--set", "volumeprovider.secretAccess=all")
	if !strings.Contains(out, "volumeprovider.secretAccess") {
		t.Fatalf("the render's error does not name volumeprovider.secretAccess: %s", out)
	}
}

// The volumeprovider's role grants what core's pkg/volumeprovider does, and
// no more: no wildcard, no delete, no other group.
func TestVolumeproviderRole(t *testing.T) {
	objs := pool(t)
	cluster, _ := bound(t, objs)
	var all []map[string]any
	for _, name := range cluster {
		all = append(all, rules(t, charttest.Find(t, objs, "ClusterRole", name))...)
	}
	for _, r := range all {
		for _, f := range []string{"apiGroups", "resources", "verbs"} {
			if slices.Contains(strs(r[f]), "*") {
				t.Errorf("a rule has a wildcard %s: %v", f, r)
			}
		}
		if slices.Contains(strs(r["verbs"]), "delete") || slices.Contains(strs(r["verbs"]), "deletecollection") {
			t.Errorf("a rule grants delete: %v", r)
		}
		if slices.Contains(strs(r["apiGroups"]), "compute.ectobase.dev") {
			t.Errorf("a rule grants the compute group: %v", r)
		}
	}
	const storage, runtime = "storage.ectobase.dev", "runtime.ectobase.dev"
	for _, g := range []struct{ group, resource, verbs string }{
		// The cache and the reads past it.
		{storage, "volumes", "get list watch patch"},
		{storage, "volumes/status", "patch"},
		{storage, "volumeclasses", "get list watch"},
		// The pool's labels' apply (it never creates the pool) and its status update.
		{storage, "volumepools", "get list watch patch"},
		{storage, "volumepools/status", "update"},
		{runtime, "volumeattachments", "get list watch patch"},
		{runtime, "volumeattachments/status", "patch"},
		{runtime, "fences", "get list watch"},
		{runtime, "fences/status", "patch"},
		{runtime, "hostproviderstatuses", "get list watch"},
		{"coordination.k8s.io", "leases", "get create update"},
		{"", "events", "create patch"},
	} {
		for _, v := range strings.Fields(g.verbs) {
			if !grants(all, g.group, g.resource, v) {
				t.Errorf("no rule grants %s on %s/%s", v, g.group, g.resource)
			}
		}
	}
	if grants(all, storage, "volumes", "update") || grants(all, storage, "volumeclasses", "patch") || grants(all, runtime, "fences", "patch") ||
		grants(all, storage, "volumepools", "create") || grants(all, runtime, "hostproviderstatuses", "create") {
		t.Errorf("the role grants more than core's volumeprovider uses: %v", all)
	}
}
