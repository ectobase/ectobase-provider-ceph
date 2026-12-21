// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"

	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// registeredPool checks, before the volumeprovider starts, that an
// operator registered it: VolumePool pool exists and its spec.identityRef
// names the identity cfg authenticates as, the ServiceAccount
// ectobase-providers/<name> by name and UID. Central admits the pool's
// facts (its status, its Fence entries, its reports) only from that
// identity, and the provider never creates the pool. It returns the pool.
func registeredPool(ctx context.Context, cfg *rest.Config, pool string) (*storagev1alpha1.VolumePool, error) {
	s := runtime.NewScheme()
	if err := storagev1alpha1.AddToScheme(s); err != nil {
		return nil, err
	}
	c, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		return nil, err
	}
	p := &storagev1alpha1.VolumePool{}
	if err := c.Get(ctx, client.ObjectKey{Name: pool}, p); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("VolumePool %s does not exist: an operator creates it, with spec.identityRef naming this provider's ServiceAccount (%s/<name>, by name and UID), before the provider starts", pool, runtimev1alpha1.ProviderNamespace)
		}
		return nil, fmt.Errorf("reading VolumePool %s: %w", pool, err)
	}
	ref := p.Spec.IdentityRef
	if ref == nil {
		return nil, fmt.Errorf("VolumePool %s registers no provider identity: an operator sets spec.identityRef to this provider's ServiceAccount (%s/<name>, by name and UID)", pool, runtimev1alpha1.ProviderNamespace)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	review, err := cs.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("asking central who this provider is (SelfSubjectReview): %w", err)
	}
	want := "system:serviceaccount:" + runtimev1alpha1.ProviderNamespace + ":" + ref.Name
	if u := review.Status.UserInfo; u.Username != want || u.UID != string(ref.UID) {
		return nil, fmt.Errorf("VolumePool %s registers the provider identity %s (UID %s), but this provider runs as %s (UID %q): central would refuse its reports", pool, want, ref.UID, u.Username, u.UID)
	}
	return p, nil
}
