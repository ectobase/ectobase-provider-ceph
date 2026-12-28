// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centraltest

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crenvtest "sigs.k8s.io/controller-runtime/pkg/envtest"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// StartSite boots an API server that has nothing to do with central: that of cell. The
// runtime kinds in it are CRDs that take anything, so what a cell's own API would refuse is
// accepted here, as from a cell that is not to be trusted. It stops with the test.
func StartSite(t testing.TB, cell runtimev1alpha1.CellObjectReference) (client.Client, *rest.Config) {
	t.Helper()
	env, err := envtest.Start(envtest.Options{CRDs: crenvtest.CRDInstallOptions{CRDs: []*apiextensionsv1.CustomResourceDefinition{
		anyRuntimeKind("VolumeAttachment", "volumeattachments", apiextensionsv1.NamespaceScoped),
		anyRuntimeKind("Fence", "fences", apiextensionsv1.NamespaceScoped),
		anyRuntimeKind("Host", "hosts", apiextensionsv1.ClusterScoped),
		anyRuntimeKind("HostProviderStatus", "hostproviderstatuses", apiextensionsv1.ClusterScoped),
		anyRuntimeKind("CellIdentity", "cellidentities", apiextensionsv1.ClusterScoped)}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stopping the API server of %s: %v", cell.Name, err)
		}
	})
	c, err := client.New(env.Config, client.Options{Scheme: Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultElectionNamespace}},
		// What a provider asks a cell's API first: whose it is.
		&runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName}, Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: cell}},
	} {
		if err := c.Create(context.Background(), obj); err != nil {
			t.Fatal(err)
		}
	}
	return c, env.Config
}

func anyRuntimeKind(kind, plural string, scope apiextensionsv1.ResourceScope) *apiextensionsv1.CustomResourceDefinition {
	gv, anything := runtimev1alpha1.SchemeGroupVersion, true
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: plural + "." + gv.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{Group: gv.Group, Scope: scope,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: kind, ListKind: kind + "List", Plural: plural, Singular: strings.ToLower(kind)},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{Name: gv.Version, Served: true, Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{Status: &apiextensionsv1.CustomResourceSubresourceStatus{}},
				Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
					Type: "object", XPreserveUnknownFields: &anything}}}}}}
}
