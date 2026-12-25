// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type object = map[string]any

// Cluster are the args with which a render asks a cluster (lookup): one that knows the
// kinds of objs, and has the Namespace kube-system and, in the namespace ns, the Secrets and
// Issuers named "Secret/<name>" and "Issuer/<name>".
func Cluster(t testing.TB, objs []*unstructured.Unstructured, ns string, has ...string) []string {
	t.Helper()
	kinds := map[schema.GroupVersionKind]bool{}
	for _, o := range objs {
		kinds[o.GroupVersionKind()] = true
	}
	for _, k := range []string{"Namespace", "Secret"} {
		kinds[schema.GroupVersionKind{Version: "v1", Kind: k}] = true
	}
	kinds[schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Issuer"}] = true

	resources, groups := map[schema.GroupVersion][]any{}, []any{}
	for k := range kinds {
		gv := k.GroupVersion()
		if len(resources[gv]) == 0 && k.Group != "" {
			version := object{"groupVersion": gv.String(), "version": k.Version}
			groups = append(groups, object{"name": k.Group, "versions": []any{version}, "preferredVersion": version})
		}
		namespaced := k.Kind != "Namespace" && !strings.HasPrefix(k.Kind, "Cluster")
		resources[gv] = append(resources[gv], object{"name": plural(k.Kind), "kind": k.Kind, "namespaced": namespaced, "verbs": []any{"get"}})
	}
	answers := map[string]object{
		"/version":                       {"major": "1", "minor": "33", "gitVersion": "v1.33.0"},
		"/api":                           {"kind": "APIVersions", "versions": []any{"v1"}},
		"/apis":                          {"kind": "APIGroupList", "apiVersion": "v1", "groups": groups},
		"/api/v1/namespaces/kube-system": {"kind": "Namespace", "apiVersion": "v1", "metadata": object{"name": "kube-system"}},
	}
	for gv, rs := range resources {
		answers[path(gv)] = object{"kind": "APIResourceList", "groupVersion": gv.String(), "resources": rs}
	}
	for _, h := range has {
		kind, name, _ := strings.Cut(h, "/")
		gv := schema.GroupVersion{Version: "v1"}
		if kind == "Issuer" {
			gv.Group = "cert-manager.io"
		}
		answers[path(gv)+"/namespaces/"+ns+"/"+plural(kind)+"/"+name] = object{"kind": kind, "apiVersion": gv.String(), "metadata": object{"name": name, "namespace": ns}}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer, code := answers[r.URL.Path], http.StatusOK
		if answer == nil {
			code = http.StatusNotFound
			answer = object{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": code}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(srv.Close)
	return []string{"--dry-run=server", "--disable-openapi-validation", "--kube-apiserver", srv.URL}
}

func path(gv schema.GroupVersion) string {
	if gv.Group == "" {
		return "/api/" + gv.Version
	}
	return "/apis/" + gv.String()
}

func plural(kind string) string {
	if strings.HasSuffix(kind, "y") {
		return strings.ToLower(kind[:len(kind)-1]) + "ies"
	}
	return strings.ToLower(kind) + "s"
}
