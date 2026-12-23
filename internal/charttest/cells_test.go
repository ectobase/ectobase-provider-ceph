// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

// uidA and uidB are the ComputeCells' UIDs in the cells below.
const uidA, uidB = "6e6a4a1c-3f0d-4a7e-9d0c-0d6f3a3b1a01", "6e6a4a1c-3f0d-4a7e-9d0c-0d6f3a3b1a02"

// twoCells is a list of two cells, as JSON.
const twoCells = `[{"name":"cell-a","uid":"` + uidA + `","hostRanges":["10.1.0.0/24","fd00:1::/64"],"kubeconfigSecret":"s-a","api":{"cidr":"172.18.0.2/32","port":30443}},` +
	`{"name":"cell-b","uid":"` + uidB + `","hostRanges":["10.2.0.0/24"],"kubeconfigSecret":"s-b","api":{"cidr":"172.18.0.3/32","port":30443}}]`

// pod returns a Deployment's pod annotations, its volumes by name and the
// container's mount paths by volume.
func pod(t *testing.T, d *unstructured.Unstructured, container string) (annotations map[string]string, volumes map[string]map[string]any, paths map[string]string) {
	t.Helper()
	annotations, _, _ = unstructured.NestedStringMap(d.Object, "spec", "template", "metadata", "annotations")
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
	return annotations, volumes, paths
}

// requireCells requires that the Deployment reads the ConfigMap's cells, and
// that every cell's kubeconfig is in the mounted directory of its own Secret.
func requireCells(t *testing.T, objs []*unstructured.Unstructured, d *unstructured.Unstructured, container, configMap string, secrets map[string]string) {
	t.Helper()
	_, volumes, paths := pod(t, d, container)
	if !slices.Contains(charttest.ContainerArgs(t, d, container), "--cells-config="+paths["cells-config"]+"/cells.yaml") {
		t.Errorf("args %q do not name the cells' file in %q", charttest.ContainerArgs(t, d, container), paths["cells-config"])
	}
	if name, _, _ := unstructured.NestedString(volumes["cells-config"], "configMap", "name"); name != configMap {
		t.Errorf("the cells' file is from ConfigMap %q, want %s", name, configMap)
	}
	cm := charttest.Find(t, objs, "ConfigMap", configMap)
	if cm.GetNamespace() != d.GetNamespace() {
		t.Errorf("the ConfigMap is in %s, the pod in %s", cm.GetNamespace(), d.GetNamespace())
	}
	data, _, _ := unstructured.NestedString(cm.Object, "data", "cells.yaml")
	// What core's providercell.Load reads, strictly.
	var file struct {
		Cells []struct {
			Name       string   `json:"name"`
			UID        string   `json:"uid"`
			Kubeconfig string   `json:"kubeconfig"`
			HostRanges []string `json:"hostRanges"`
		} `json:"cells"`
	}
	if err := yaml.UnmarshalStrict([]byte(data), &file); err != nil {
		t.Fatalf("%v:\n%s", err, data)
	}
	if len(file.Cells) != len(secrets) {
		t.Fatalf("%d cells, want %d", len(file.Cells), len(secrets))
	}
	uids := map[string]string{"cell-a": uidA, "cell-b": uidB}
	ranges := map[string][]string{"cell-a": {"10.1.0.0/24", "fd00:1::/64"}, "cell-b": {"10.2.0.0/24"}}
	for _, c := range file.Cells {
		if c.UID != uids[c.Name] || !slices.Equal(c.HostRanges, ranges[c.Name]) {
			t.Errorf("cell %+v", c)
		}
		v := "cell-" + c.Name
		if secret, _, _ := unstructured.NestedString(volumes[v], "secret", "secretName"); secret != secrets[c.Name] || c.Kubeconfig != paths[v]+"/kubeconfig" {
			t.Errorf("cell %s: kubeconfig %s, Secret %q mounted at %q", c.Name, c.Kubeconfig, secret, paths[v])
		}
		// Another cell, and central, are served without it.
		if optional, _, _ := unstructured.NestedBool(volumes[v], "secret", "optional"); !optional {
			t.Errorf("the pod does not start without the Secret of cell %s", c.Name)
		}
	}
}

// refusals are lists of cells that core's providercell.Validate refuses, or
// that lack their Secret, and what the render says.
var refusals = map[string]struct{ cells, want string }{
	"no name":        {`[{"uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"}]`, "[0].name is required"},
	"a bad name":     {`[{"name":"../a","uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"}]`, "is no ComputeCell's name"},
	"no UID":         {`[{"name":"a","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"}]`, "[0] (a): uid is required"},
	"no ranges":      {`[{"name":"a","uid":"u","kubeconfigSecret":"s"}]`, "[0] (a): hostRanges is required"},
	"empty ranges":   {`[{"name":"a","uid":"u","hostRanges":[],"kubeconfigSecret":"s"}]`, "[0] (a): hostRanges is required"},
	"ranges as text": {`[{"name":"a","uid":"u","hostRanges":"10.1.0.0/24","kubeconfigSecret":"s"}]`, "hostRanges must be a list"},
	"an address":     {`[{"name":"a","uid":"u","hostRanges":["10.1.0.1"],"kubeconfigSecret":"s"}]`, `"10.1.0.1" is no prefix`},
	"no Secret":      {`[{"name":"a","uid":"u","hostRanges":["10.1.0.0/24"]}]`, "[0] (a): kubeconfigSecret is required"},
	"one name twice": {`[{"name":"a","uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"},{"name":"a","uid":"v","hostRanges":["10.2.0.0/24"],"kubeconfigSecret":"s"}]`, "[0] (a) and "},
	"one UID twice":  {`[{"name":"a","uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"},{"name":"b","uid":"u","hostRanges":["10.2.0.0/24"],"kubeconfigSecret":"s"}]`, "have the same uid u"},
	"one range twice": {`[{"name":"a","uid":"u","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"},{"name":"b","uid":"v","hostRanges":["10.1.0.0/24"],"kubeconfigSecret":"s"}]`,
		"have the same host range 10.1.0.0/24"},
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

// rule is an egress rule to one API, as egress prints it.
func rule(cidr string, port int) string {
	return fmt.Sprint(map[string]any{"to": []any{map[string]any{"ipBlock": map[string]any{"cidr": cidr}}}, "ports": []any{map[string]any{"port": port}}})
}

const deployment = charttest.Release + "-volumeprovider-a"

// By default the volumeprovider serves central alone, does not advertise
// delegation, and no policy limits what it connects to.
func TestNoCellsByDefault(t *testing.T) {
	objs := pool(t)
	for _, a := range charttest.ContainerArgs(t, charttest.Find(t, objs, "Deployment", deployment), "volumeprovider") {
		if strings.HasPrefix(a, "--cells-config") || strings.HasPrefix(a, "--enable-delegation") {
			t.Errorf("args have %s", a)
		}
	}
	for _, o := range objs {
		if o.GetKind() == "NetworkPolicy" || o.GetKind() == "ConfigMap" && strings.HasSuffix(o.GetName(), "-cells") {
			t.Errorf("the render has %s %s", o.GetKind(), o.GetName())
		}
	}
}

// The cells' file and its Secrets reach the volumeprovider, and a change of
// the file restarts it.
func TestCells(t *testing.T) {
	objs := pool(t, "--set-json", "volumePools[0].cells="+twoCells)
	d := charttest.Find(t, objs, "Deployment", deployment)
	requireCells(t, objs, d, "volumeprovider", deployment+"-cells", map[string]string{"cell-a": "s-a", "cell-b": "s-b"})

	sum := func(cells string) string {
		a, _, _ := pod(t, charttest.Find(t, pool(t, "--set-json", "volumePools[0].cells="+cells), "Deployment", deployment), "volumeprovider")
		return a["checksum/cells-config"]
	}
	before := sum(twoCells)
	if before == "" || before != sum(twoCells) {
		t.Errorf("checksum %q, then %q, of the same cells", before, sum(twoCells))
	}
	if before == sum(strings.Replace(twoCells, "10.2.0.0", "10.3.0.0", 1)) {
		t.Error("another host range does not restart the volumeprovider")
	}
}

func TestDelegationIsEnabledByABool(t *testing.T) {
	args := charttest.ContainerArgs(t, charttest.Find(t, pool(t, "--set", "volumeprovider.enableDelegation=true"), "Deployment", deployment), "volumeprovider")
	if !slices.Contains(args, "--enable-delegation=true") {
		t.Errorf("args %q", args)
	}
	if out := charttest.RenderError(t, chart, "--set-json", `volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p"}}]`,
		"--set-string", "volumeprovider.enableDelegation=false"); !strings.Contains(out, "volumeprovider.enableDelegation must be true or false") {
		t.Errorf("the string false: %s", out)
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

func TestIncompleteCellsAreRefused(t *testing.T) {
	for name, tc := range refusals {
		t.Run(name, func(t *testing.T) {
			out := charttest.RenderError(t, chart, "--set-json", `volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p"},"cells":`+tc.cells+`}]`)
			if !strings.Contains(out, tc.want) || !strings.Contains(out, "volumePools (a).cells") {
				t.Errorf("the render says %s, want %q", out, tc.want)
			}
		})
	}
}

// The egress policy lists each cell's API and the operator's own rules, and
// is refused without either: it would cut the volumeprovider off.
func TestEgressPolicy(t *testing.T) {
	cells, on := []string{"--set-json", "volumePools[0].cells=" + twoCells}, []string{"--set", "egressPolicy.enabled=true"}
	others := []string{"--set-json", `egressPolicy.others=[{"to":[{"ipBlock":{"cidr":"172.20.0.0/16"}}]}]`}
	objs := pool(t, slices.Concat(cells, on, others)...)
	want := "[" + rule("172.18.0.2/32", 30443) + " " + rule("172.18.0.3/32", 30443) + " map[to:[map[ipBlock:map[cidr:172.20.0.0/16]]]]]"
	if got := egress(t, objs, deployment); got != want {
		t.Errorf("egress\n%s, want\n%s", got, want)
	}
	selector, _, _ := unstructured.NestedStringMap(charttest.Find(t, objs, "NetworkPolicy", deployment).Object, "spec", "podSelector", "matchLabels")
	labels, _, _ := unstructured.NestedStringMap(charttest.Find(t, objs, "Deployment", deployment).Object, "spec", "selector", "matchLabels")
	if fmt.Sprint(selector) != fmt.Sprint(labels) || len(labels) == 0 {
		t.Errorf("the policy selects %v, the Deployment %v", selector, labels)
	}
	base := []string{"--set-json", `volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p"}}]`}
	if out := charttest.RenderError(t, chart, slices.Concat(base, cells, on)...); !strings.Contains(out, "egressPolicy.others is required") {
		t.Errorf("without others: %s", out)
	}
	if out := charttest.RenderError(t, chart, slices.Concat(base, cells, on, others, []string{"--set-json", "volumePools[0].cells[1].api=null"})...); !strings.Contains(out, "[1]: api.cidr and api.port are required") {
		t.Errorf("a cell without api: %s", out)
	}
}

// A release for a pool that another one registered runs as that release's
// ServiceAccount, and has no identity, rights or registration of its own: a
// second registration would take the pool from the first. It shares no object
// with the first.
func TestAReleaseForAnotherReleasesPool(t *testing.T) {
	values := `volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p","provisioner":"x","capacity":"1Gi","ceph-pool":"rbd"}%s}]`
	first := charttest.Render(t, chart, "--set-json", fmt.Sprintf(values, `,"cells":`+twoCells))
	out, err := exec.Command("helm", "template", "cell-b", chart, "--namespace", charttest.Namespace, "--set", "volumeplugin.enabled=false",
		"--set", "volumeprovider.secretAccess=cluster", "--set-json", fmt.Sprintf(values, `,"serviceAccount":"`+serviceAccount+`","cells":`+twoCells)).Output()
	if err != nil {
		t.Fatal(err)
	}
	var second []*unstructured.Unstructured
	for _, doc := range strings.Split(string(out), "\n---\n") {
		o := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(doc), &o.Object); err != nil {
			t.Fatal(err)
		}
		if o.Object != nil {
			second = append(second, o)
		}
	}
	names := map[string]bool{}
	for _, o := range first {
		names[o.GetKind()+"/"+o.GetNamespace()+"/"+o.GetName()] = true
	}
	var kinds []string
	for _, o := range second {
		kinds = append(kinds, o.GetKind())
		if n := o.GetKind() + "/" + o.GetNamespace() + "/" + o.GetName(); names[n] {
			t.Errorf("both releases have %s", n)
		}
	}
	if !slices.Equal(kinds, []string{"ConfigMap", "Deployment"}) {
		t.Errorf("the release renders %v, want its ConfigMap and Deployment alone", kinds)
	}
	d := charttest.Find(t, second, "Deployment", "cell-b-volumeprovider-a")
	if sa, _, _ := unstructured.NestedString(d.Object, "spec", "template", "spec", "serviceAccountName"); sa != serviceAccount {
		t.Errorf("it runs as %q, want %s", sa, serviceAccount)
	}
}
