// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// runRegister runs the register subcommand: an operator's, or the chart's
// Job after each install and upgrade. Central lets no provider register
// itself.
func runRegister(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("register", flag.ContinueOnError)
	fs.SetOutput(stderr)
	kubeconfig := fs.String("kubeconfig", "", "Kubeconfig of central; empty uses the in-cluster config or $KUBECONFIG.")
	pool := fs.String("pool", "", "The VolumePool to register the provider on (required); created if there is none.")
	account := fs.String("service-account", "", "The provider's ServiceAccount, of the namespace "+runtimev1alpha1.ProviderNamespace+" (required).")
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		return 0
	} else if err != nil {
		return 2
	}
	if *pool == "" || *account == "" || fs.NArg() > 0 {
		_, _ = fmt.Fprintln(stderr, "usage: ectobase-ceph-volumeprovider register --pool=POOL --service-account=NAME [--kubeconfig=PATH]")
		return 2
	}
	cfg, err := restConfig(*kubeconfig)
	if err == nil {
		err = registerPool(ctrl.SetupSignalHandler(), cfg, *pool, *account)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "VolumePool %s registers ServiceAccount %s/%s\n", *pool, runtimev1alpha1.ProviderNamespace, *account)
	return 0
}

// registerPool registers the providers' ServiceAccount account, by name and
// UID, as the identity of VolumePool pool. It creates the pool or updates
// the one there, and never deletes it: its UID is the installation.
func registerPool(ctx context.Context, cfg *rest.Config, pool, account string) error {
	s := runtime.NewScheme()
	if err := errors.Join(corev1.AddToScheme(s), storagev1alpha1.AddToScheme(s)); err != nil {
		return err
	}
	c, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		return err
	}
	sa := &corev1.ServiceAccount{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.ProviderNamespace, Name: account}, sa); err != nil {
		return fmt.Errorf("reading the provider's ServiceAccount: %w", err)
	}
	ref := storagev1alpha1.ProviderIdentityReference{Name: sa.Name, UID: sa.UID}
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		p := &storagev1alpha1.VolumePool{}
		err := c.Get(ctx, client.ObjectKey{Name: pool}, p)
		if apierrors.IsNotFound(err) {
			return c.Create(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: pool}, Spec: storagev1alpha1.VolumePoolSpec{IdentityRef: &ref}})
		}
		if err != nil || (p.Spec.IdentityRef != nil && *p.Spec.IdentityRef == ref) {
			return err
		}
		p.Spec.IdentityRef = &ref
		return c.Update(ctx, p)
	})
	if err != nil {
		return fmt.Errorf("registering the provider on VolumePool %s: %w", pool, err)
	}
	return nil
}
