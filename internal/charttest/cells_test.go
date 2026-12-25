// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

// pod returns a Deployment's volumes by name, and the container's mount paths by volume.
func pod(t *testing.T, d *unstructured.Unstructured, container string) (volumes map[string]map[string]any, paths map[string]string) {
	t.Helper()
	volumes, paths = map[string]map[string]any{}, map[string]string{}
	vs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "volumes")
	for _, v := range vs {
		volumes[v.(map[string]any)["name"].(string)] = v.(map[string]any)
	}
	ms, _, _ := unstructured.NestedSlice(charttest.Container(t, d, container), "volumeMounts")
	for _, m := range ms {
		m := m.(map[string]any)
		if m["subPath"] == nil { // a subPath mount never sees a renewed Secret
			paths[m["name"].(string)] = m["mountPath"].(string)
		}
	}
	return volumes, paths
}

// egress returns the egress rules of the one NetworkPolicy, as text.
func egress(t *testing.T, objs []*unstructured.Unstructured, name string) string {
	t.Helper()
	np := charttest.Find(t, objs, "NetworkPolicy", name)
	if types, _, _ := unstructured.NestedStringSlice(np.Object, "spec", "policyTypes"); !slices.Equal(types, []string{"Egress"}) {
		t.Errorf("policyTypes %v", types)
	}
	rules, _, _ := unstructured.NestedSlice(np.Object, "spec", "egress")
	return fmt.Sprint(rules)
}

const deployment = charttest.Release + "-volumeprovider-a"

// By default no policy limits what the volumeprovider connects to, and another PKI than
// cert-manager makes its certificate.
func TestDefaults(t *testing.T) {
	for _, o := range pool(t) {
		if o.GetKind() == "NetworkPolicy" || o.GetKind() == "Certificate" {
			t.Errorf("the render has %s %s", o.GetKind(), o.GetName())
		}
	}
}

// Every volumeprovider has the ConfigMap of the cells it knows, may read and update that one
// and no other, and has the Secret with its pool's certificate, without which it starts too,
// to say so.
func TestCells(t *testing.T) {
	const known = charttest.Release + "-known-cells"
	objs := pool(t)
	d := charttest.Find(t, objs, "Deployment", deployment)
	volumes, paths := pod(t, d, "volumeprovider")
	args := charttest.ContainerArgs(t, d, "volumeprovider")
	for _, want := range []string{"--known-cells=" + paths["known-cells"], "--known-cells-configmap=" + providerNamespace + "/" + known, "--cell-certificate-dir=" + paths["cell-certificate"]} {
		if !slices.Contains(args, want) || strings.HasSuffix(want, "=") {
			t.Errorf("args %q, want %s", args, want)
		}
	}
	if name, _, _ := unstructured.NestedString(volumes["known-cells"], "configMap", "name"); name != known {
		t.Errorf("the known cells are mounted from ConfigMap %q", name)
	}
	cm := charttest.Find(t, objs, "ConfigMap", known)
	if _, ok := cm.Object["data"]; ok || cm.GetNamespace() != d.GetNamespace() {
		t.Errorf("the chart fills the ConfigMap, or puts it into %s: %v", cm.GetNamespace(), cm.Object["data"])
	}
	may := []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"configmaps"}, "resourceNames": []any{known}, "verbs": []any{"get", "update"}}}
	if rules := charttest.Find(t, objs, "Role", known).Object["rules"]; fmt.Sprint(rules) != fmt.Sprint(may) {
		t.Errorf("rules %v, want %v", rules, may)
	}
	if s := fmt.Sprint(charttest.Find(t, objs, "RoleBinding", known).Object["subjects"]); s != fmt.Sprint([]any{map[string]any{"kind": "ServiceAccount", "name": serviceAccount, "namespace": providerNamespace}}) {
		t.Errorf("the Role is bound to %s", s)
	}

	const secret = deployment + "-cells"
	if name, _, _ := unstructured.NestedString(volumes["cell-certificate"], "secret", "secretName"); name != secret {
		t.Errorf("the certificate is from Secret %q", name)
	}
	if optional, _, _ := unstructured.NestedBool(volumes["cell-certificate"], "secret", "optional"); !optional {
		t.Error("without the Secret of its certificate the pod waits, and the volumeprovider cannot say what is missing")
	}
	c := charttest.Find(t, pool(t, "--set", "certManager.enabled=true"), "Certificate", secret)
	spec := c.Object["spec"].(map[string]any)
	if spec["secretName"] != secret || c.GetNamespace() != providerNamespace || spec["commonName"] != "system:provider:volumepool/p" ||
		fmt.Sprint(spec["subject"]) != "map[organizations:[ectobase:cell-providers]]" || fmt.Sprint(spec["usages"]) != "[digital signature client auth]" ||
		fmt.Sprint(spec["issuerRef"]) != "map[kind:Issuer name:ectobase-provider-ca]" {
		t.Errorf("the Certificate %s/%s: %v", c.GetNamespace(), c.GetName(), spec)
	}
	if out := charttest.RenderError(t, chart, "--set-json", `volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"`+strings.Repeat("p", 38)+`"}}]`,
		"--set", "certManager.enabled=true"); !strings.Contains(out, "more than 64 characters") {
		t.Errorf("a pool with a name of 38 characters: %s", out)
	}
}

// In a cluster that lacks what a certificate comes from, the chart fails and names it; a pod
// that never gets ready would not.
func TestTheCertificatesAreRequired(t *testing.T) {
	const secret = deployment + "-cells"
	issued := []string{"--set", "certManager.enabled=true"}
	onePool := []string{"--set-json", `volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p"}}]`}
	hosts := []string{"--set", "volumeplugin.enabled=true", "--set-json", `volumeplugin.hosts=[{"name":"h1","node":"n1"},{"name":"h2","node":"n2"}]`}
	for name, tc := range map[string]struct {
		args      []string
		namespace string
		has       []string
		want      string // "": it renders
	}{
		"no Secret":            {onePool, providerNamespace, []string{"Issuer/ectobase-provider-ca"}, "the Secret " + secret + " is not in ectobase-providers"},
		"the Secret":           {onePool, providerNamespace, []string{"Secret/" + secret}, ""},
		"no Issuer":            {slices.Concat(onePool, issued), providerNamespace, nil, "certManager.enabled needs the Issuer ectobase-provider-ca"},
		"the Issuer":           {slices.Concat(onePool, issued), providerNamespace, []string{"Issuer/ectobase-provider-ca"}, ""},
		"certManager a string": {slices.Concat(onePool, []string{"--set-string", "certManager.enabled=false"}), providerNamespace, nil, "certManager.enabled must be true or false"},
		"one host without":     {hosts, charttest.Namespace, []string{"Secret/ectobase-volumeplugin-h1"}, "the Secret ectobase-volumeplugin-h2 is not in " + charttest.Namespace},
		"every host with":      {hosts, charttest.Namespace, []string{"Secret/ectobase-volumeplugin-h1", "Secret/ectobase-volumeplugin-h2"}, ""},
	} {
		known := charttest.Render(t, chart, slices.Concat(onePool, issued, hosts)...)
		args := slices.Concat(tc.args, charttest.Cluster(t, known, tc.namespace, tc.has...))
		if tc.want == "" {
			charttest.Render(t, chart, args...)
		} else if out := charttest.RenderError(t, chart, args...); !strings.Contains(out, tc.want) {
			t.Errorf("%s: %s", name, out)
		}
	}
}

// The limit of a cell's fence obligations is the binary's own unless it is set.
func TestFenceObligationLimit(t *testing.T) {
	limit := func(args ...string) string {
		for _, a := range charttest.ContainerArgs(t, charttest.Find(t, pool(t, args...), "Deployment", deployment), "volumeprovider") {
			if v, ok := strings.CutPrefix(a, "--fence-obligation-limit"); ok {
				return v
			}
		}
		return ""
	}
	if got := limit(); got != "" {
		t.Errorf("by default --fence-obligation-limit%s", got)
	}
	if got := limit("--set", "volumeprovider.flags.fence-obligation-limit=500"); got != "=500" {
		t.Errorf("--fence-obligation-limit%s, want =500", got)
	}
}

// The egress policy has the operator's own rules, and is refused without: it would cut the
// volumeprovider off.
func TestEgressPolicy(t *testing.T) {
	on := []string{"--set", "egressPolicy.enabled=true"}
	others := []string{"--set-json", `egressPolicy.others=[{"to":[{"ipBlock":{"cidr":"172.20.0.0/16"}}]}]`}
	objs := pool(t, slices.Concat(on, others)...)
	want := "[map[to:[map[ipBlock:map[cidr:172.20.0.0/16]]]]]"
	if got := egress(t, objs, deployment); got != want {
		t.Errorf("egress\n%s, want\n%s", got, want)
	}
	selector, _, _ := unstructured.NestedStringMap(charttest.Find(t, objs, "NetworkPolicy", deployment).Object, "spec", "podSelector", "matchLabels")
	labels, _, _ := unstructured.NestedStringMap(charttest.Find(t, objs, "Deployment", deployment).Object, "spec", "selector", "matchLabels")
	if fmt.Sprint(selector) != fmt.Sprint(labels) || len(labels) == 0 {
		t.Errorf("the policy selects %v, the Deployment %v", selector, labels)
	}
	base := []string{"--set-json", `volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p"}}]`}
	if out := charttest.RenderError(t, chart, slices.Concat(base, on)...); !strings.Contains(out, "egressPolicy.others is required") {
		t.Errorf("without others: %s", out)
	}
}
