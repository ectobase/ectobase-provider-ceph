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

// coreRole is core's ClusterRole for volume providers, which its own chart
// renders.
const coreRole = "ectobase-volume-provider"

// bound returns the roles bound to the volumeprovider's ServiceAccount: of
// ClusterRoleBindings by name, of RoleBindings by "<namespace>/<kind>/<name>".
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
		if o.GetKind() == "ClusterRoleBinding" {
			cluster = append(cluster, name)
		} else {
			namespaced = append(namespaced, o.GetNamespace()+"/"+kind+"/"+name)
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
		if name != coreRole && grants(rules(t, charttest.Find(t, objs, "ClusterRole", name)), "", "secrets", "get") {
			out = append(out, "*")
		}
	}
	for _, b := range namespaced {
		ns, role, _ := strings.Cut(b, "/")
		kind, name, _ := strings.Cut(role, "/")
		if grants(rules(t, charttest.Find(t, objs, kind, name)), "", "secrets", "get") {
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

// The role is there without a list: who makes the namespace of a tenant binds it there.
func TestVolumeproviderSecretsRoleIsAlwaysThere(t *testing.T) {
	role := charttest.Find(t, pool(t), "ClusterRole", charttest.Release+"-volumeprovider-secrets")
	if !grants(rules(t, role), "", "secrets", "get") {
		t.Fatalf("%s does not allow to get Secrets", role.GetName())
	}
}

// The key of the providers' CA is in the namespace of the providers.
func TestVolumeproviderNeverReadsTheProvidersSecrets(t *testing.T) {
	out := charttest.RenderError(t, chart, "--set-json",
		`volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"a"}}]`,
		"--set-json", `volumeprovider.secretNamespaces=["tenant-a","`+providerNamespace+`"]`)
	if !strings.Contains(out, "must not contain "+providerNamespace) {
		t.Fatalf("the render's error does not name %s: %s", providerNamespace, out)
	}
}

// The volumeprovider has the rights core's chart gives a volume provider,
// and by name its two Leases and the ConfigMap in which it keeps the cells it knows.
func TestVolumeproviderRights(t *testing.T) {
	const known = charttest.Release + "-known-cells"
	objs := pool(t)
	want := []string{"ectobase-system/Role/" + serviceAccount + "-provider-lease", providerNamespace + "/Role/" + serviceAccount + "-leader-election", providerNamespace + "/Role/" + known}
	if cluster, namespaced := bound(t, objs); !slices.Equal(cluster, []string{coreRole}) || !slices.Equal(namespaced, want) {
		t.Fatalf("the volumeprovider's roles: %v and %v, want %s and %v", cluster, namespaced, coreRole, want)
	}
	for _, l := range []struct{ role, namespace, lease string }{
		{serviceAccount + "-provider-lease", "ectobase-system", "volume-pool.p"},
		{serviceAccount + "-leader-election", providerNamespace, "volumeprovider-p.storage.ectobase.dev"},
	} {
		role := charttest.Find(t, objs, "Role", l.role)
		if role.GetNamespace() != l.namespace {
			t.Errorf("Role %s is in %s, want %s", l.role, role.GetNamespace(), l.namespace)
		}
		for _, r := range rules(t, role) {
			named := slices.Equal(strs(r["resourceNames"]), []string{l.lease})
			if !slices.Equal(strs(r["resources"]), []string{"leases"}) || (!named && !slices.Equal(strs(r["verbs"]), []string{"create"})) ||
				(named && !slices.Equal(strs(r["verbs"]), []string{"get", "update", "patch"})) {
				t.Errorf("Role %s grants %v", l.role, r)
			}
		}
	}
}

// The chart registers each pool's provider by a Job after every install
// and upgrade, as an identity outside the providers' namespace that may
// write only these VolumePools and delete none. A VolumePool is no object
// of the release, so no upgrade or uninstall replaces it.
func TestTheChartRegistersThePools(t *testing.T) {
	objs := pool(t)
	name := charttest.Release + "-register"
	for _, o := range objs {
		if o.GetKind() == "VolumePool" {
			t.Errorf("the release owns VolumePool %s: an uninstall deletes it", o.GetName())
		}
	}
	job := charttest.Find(t, objs, "Job", name+"-a")
	if job.GetNamespace() != charttest.Namespace || charttest.Find(t, objs, "ServiceAccount", name).GetNamespace() != charttest.Namespace {
		t.Error("the Job or its ServiceAccount is not in the release's namespace")
	}
	if h := job.GetAnnotations()["helm.sh/hook"]; h != "post-install,post-upgrade" {
		t.Errorf("hook %q", h)
	}
	if sa, _, _ := unstructured.NestedString(job.Object, "spec", "template", "spec", "serviceAccountName"); sa != name {
		t.Errorf("the Job runs as %q, want %s", sa, name)
	}
	if args := charttest.ContainerArgs(t, job, "register"); !slices.Equal(args, []string{"register", "--pool=p", "--service-account=" + serviceAccount}) {
		t.Errorf("args %v", args)
	}
	for _, r := range rules(t, charttest.Find(t, objs, "ClusterRole", name)) {
		verbs := strs(r["verbs"])
		if named := slices.Equal(strs(r["resourceNames"]), []string{"p"}); !slices.Equal(strs(r["resources"]), []string{"volumepools"}) ||
			(named && !slices.Equal(verbs, []string{"get", "update"})) || (!named && !slices.Equal(verbs, []string{"create"})) {
			t.Errorf("the Job's rule %v", r)
		}
	}
	out := charttest.RenderError(t, chart, "--namespace", providerNamespace, "--set-json", `volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p"}}]`)
	if !strings.Contains(out, "another namespace than ectobase-providers") {
		t.Errorf("a release in the providers' namespace: %s", out)
	}
}

// The provider reads its ceph.conf and keyring again for every try to connect. A Secret
// that was corrected has to reach it without a restart, as it is alive all the while.
func TestACorrectedCephSecretReachesTheProvider(t *testing.T) {
	volumes, paths := pod(t, charttest.Find(t, pool(t), "Deployment", serviceAccount), "volumeprovider")
	if paths["ceph"] != "/etc/ceph" {
		t.Fatalf("the mounts that follow their volume: %v; want ceph at /etc/ceph", paths)
	}
	sources, _, _ := unstructured.NestedSlice(volumes["ceph"], "projected", "sources")
	files := map[string]string{}
	for _, s := range sources {
		name, _, _ := unstructured.NestedString(s.(map[string]any), "secret", "name")
		items, _, _ := unstructured.NestedSlice(s.(map[string]any), "secret", "items")
		for _, i := range items {
			files[i.(map[string]any)["path"].(string)] = name + "/" + i.(map[string]any)["key"].(string)
		}
	}
	if len(files) != 2 || files["ceph.conf"] != "c/ceph.conf" || files["keyring"] != "k/keyring" {
		t.Errorf("/etc/ceph has %v", files)
	}
}
