// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	"github.com/ectobase/ectobase-provider-ceph/internal/centraltest"
	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
)

// refusals is a slog handler that counts the records naming a request
// that RBAC refused, and passes every record on.
type refusals struct {
	slog.Handler
	n *atomic.Int32
}

func (h refusals) Handle(ctx context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%v", a.Key, a.Value)
		return true
	})
	if strings.Contains(strings.ToLower(b.String()), "forbidden") {
		h.n.Add(1)
	}
	return h.Handler.Handle(ctx, r)
}

func (h refusals) WithAttrs(as []slog.Attr) slog.Handler {
	return refusals{Handler: h.Handler.WithAttrs(as), n: h.n}
}

func (h refusals) WithGroup(name string) slog.Handler {
	return refusals{Handler: h.Handler.WithGroup(name), n: h.n}
}

// forbidden is the log of every volumeprovider that the tests run. TestMain sets it:
// controller-runtime keeps the first logger it is given, and none if that comes later
// than 30 seconds.
var forbidden = refusals{Handler: slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}), n: new(atomic.Int32)}

// refusesNothing fails the test at its end if RBAC refused a request in between.
func refusesNothing(t *testing.T) {
	t.Helper()
	before := forbidden.n.Load()
	t.Cleanup(func() {
		if n := forbidden.n.Load() - before; n > 0 {
			t.Errorf("the volumeprovider logged %d requests its RBAC forbids", n)
		}
	})
}

// rbacPool is the VolumePool of TestRunWithTheChartsRBAC.
const rbacPool = "pool-rbac"

// applyChartRBAC creates every ServiceAccount, role and binding the chart
// renders for a pool, and core's ClusterRole for volume providers, which it
// binds. It returns the ServiceAccounts: the provider's (its identity) and
// the registering Job's.
func applyChartRBAC(t *testing.T, c client.Client) (provider, register *corev1.ServiceAccount) {
	t.Helper()
	ctx := t.Context()
	for _, name := range []string{charttest.Namespace, runtimev1alpha1.ProviderNamespace} {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if err := c.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
	core, err := exec.CommandContext(ctx, "go", "list", "-m", "-f", "{{.Dir}}", "github.com/ectobase/ectobase").Output()
	if err != nil {
		t.Fatalf("finding core's module: %v", err)
	}
	coreChart := filepath.Join(strings.TrimSpace(string(core)), "deploy", "helm", "ectobase")
	objs := append(charttest.Render(t, chart, "--set-json",
		`volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"`+rbacPool+`","provisioner":"x","capacity":"1Gi","ceph-pool":"rbd"}}]`),
		charttest.Find(t, charttest.Render(t, coreChart, "--set", "mode=central"), "ClusterRole", "ectobase-volume-provider"))
	for _, o := range objs {
		switch o.GetKind() {
		case "ServiceAccount", "ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding", "ConfigMap":
		default:
			continue
		}
		if err := c.Create(ctx, o); err != nil {
			t.Fatalf("creating %s %s: %v", o.GetKind(), o.GetName(), err)
		}
	}
	provider, register = &corev1.ServiceAccount{}, &corev1.ServiceAccount{}
	for key, sa := range map[client.ObjectKey]*corev1.ServiceAccount{
		{Namespace: runtimev1alpha1.ProviderNamespace, Name: charttest.Release + "-volumeprovider-a"}: provider,
		{Namespace: charttest.Namespace, Name: charttest.Release + "-register"}:                       register,
	} {
		if err := c.Get(ctx, key, sa); err != nil {
			t.Fatal(err)
		}
	}
	return provider, register
}

// impersonating writes a kubeconfig of central that acts as sa.
func impersonating(t *testing.T, cen *centraltest.Central, sa *corev1.ServiceAccount) string {
	t.Helper()
	user, uid := "system:serviceaccount:"+sa.Namespace+":"+sa.Name, sa.UID
	cfg := cen.Config
	kc := clientcmdapi.NewConfig()
	kc.Clusters["central"] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	kc.AuthInfos["volumeprovider"] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData, Token: cfg.BearerToken, Impersonate: user, ImpersonateUID: string(uid)}
	kc.Contexts["central"] = &clientcmdapi.Context{Cluster: "central", AuthInfo: "volumeprovider"}
	kc.CurrentContext = "central"
	p := filepath.Join(t.TempDir(), "kubeconfig")
	if err := clientcmd.WriteToFile(*kc, p); err != nil {
		t.Fatal(err)
	}
	return p
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(90 * time.Second); !cond(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// gone reports whether err is the apiserver's answer to a UID-guarded
// apply of an object that is gone (core's applyutil.IsGone): NotFound, a
// "uid mismatch" Conflict, or Invalid on metadata.uid.
func gone(err error) bool {
	switch {
	case apierrors.IsNotFound(err):
		return true
	case apierrors.IsConflict(err):
		return strings.Contains(err.Error(), "uid mismatch")
	case apierrors.IsInvalid(err):
		return strings.Contains(err.Error(), "metadata.uid")
	}
	return false
}

// TestRunWithTheChartsRBAC runs the volumeprovider as the binary does
// (leader election on), with --kubeconfig acting as the chart's
// ServiceAccount (its UID too) and only the rights the chart binds, against
// central and the Ceph test cluster. It refuses to start until its
// VolumePool exists and registers that identity, as the chart's Job does,
// keeping the pool's UID; then it reports its pool, renews its provider
// Lease, reports a host's readiness, serves a cell with its certificate of
// the providers' CA, creates a Volume, publishes a grant
// and authorizes its bound host, unpublishes and deletes them, and no
// request of it is refused.
// The finalizer apply its reconciles make to an object deleted since the
// cache read it (setFinalizer: UID and resourceVersion guarded) answers
// "gone", not Forbidden: an apply to a missing object is a create.
func TestRunWithTheChartsRBAC(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is not set: run the tests with make test")
	}
	cen, err := centraltest.Start(os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cen.Stop(); err != nil {
			t.Error(err)
		}
	})
	c, ctx := cen.Client, t.Context()
	provider, register := applyChartRBAC(t, c)
	kubeconfig, registering := impersonating(t, cen, provider), impersonating(t, cen, register)

	refusesNothing(t)

	ceph := cephtest.Shared(t)
	dir, err := os.MkdirTemp("/tmp", "vpl-") // unix socket paths are short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	const pool, provisioner = rbacPool, "ceph-rbac"
	direct := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-direct"}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: []string{"203.0.113.0/24"}}}
	if err := c.Create(ctx, direct); err != nil {
		t.Fatal(err)
	}
	inCell := centraltest.StartCell(t, runtimev1alpha1.CellObjectReference{Name: direct.Name, UID: direct.UID}, runtimev1alpha1.VolumePoolEnforcer(pool))
	args := []string{"--kubeconfig=" + kubeconfig, "--pool=" + pool, "--provisioner=" + provisioner,
		"--capacity=10Gi", "--resync-interval=1s",
		"--known-cells=" + t.TempDir(), "--known-cells-configmap=" + runtimev1alpha1.ProviderNamespace + "/" + charttest.Release + "-known-cells",
		"--ceph-conf=" + ceph.ConfPath, "--ceph-keyring=" + ceph.KeyringPath, "--ceph-pool=" + ceph.Pool,
		"--state-dir=" + filepath.Join(dir, "state"), "--runtime-endpoint=unix://" + filepath.Join(dir, "rt.sock"),
		"--cell-certificate-dir=" + inCell.Provider}
	cfg, err := parseFlags(args)
	if err != nil {
		t.Fatal(err)
	}

	// The provider never creates its pool, and says when the pool is missing,
	// unregistered, or registers another identity.
	asProvider, err := restConfig(kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registeredPool(ctx, asProvider, pool); err == nil {
		t.Fatal("a VolumePool that is missing passes for registered")
	}
	const unregistered = "pool-unregistered"
	if err := c.Create(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: unregistered}}); err != nil {
		t.Fatal(err)
	}
	if _, err := registeredPool(ctx, asProvider, unregistered); err == nil {
		t.Fatal("a VolumePool without an identity passes for registered")
	}
	// The chart's Job registers the identity: it creates the pool, and
	// registers a changed identity on the same one. It registers no other
	// pool, and the provider registers none.
	run := func(kubeconfig, pool string) error {
		cfg, err := restConfig(kubeconfig)
		if err != nil {
			t.Fatal(err)
		}
		return registerPool(ctx, cfg, pool, provider.Name)
	}
	if err := run(registering, pool); err != nil {
		t.Fatal(err)
	}
	vp := &storagev1alpha1.VolumePool{}
	if err := c.Get(ctx, client.ObjectKey{Name: pool}, vp); err != nil {
		t.Fatal(err)
	}
	installation := vp.UID
	vp.Spec.IdentityRef.UID = "another-uid"
	if err := c.Update(ctx, vp); err != nil {
		t.Fatal(err)
	}
	if _, err := registeredPool(ctx, asProvider, pool); err == nil {
		t.Fatal("a VolumePool with another identity passes for registered")
	}
	for range 2 { // an upgrade, and one that changes nothing
		if err := run(registering, pool); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Get(ctx, client.ObjectKey{Name: pool}, vp); err != nil {
		t.Fatal(err)
	}
	if want := (storagev1alpha1.ProviderIdentityReference{Name: provider.Name, UID: provider.UID}); vp.UID != installation || *vp.Spec.IdentityRef != want {
		t.Fatalf("after an upgrade: VolumePool %s registers %+v, want the same pool (%s) and %+v", vp.UID, *vp.Spec.IdentityRef, installation, want)
	}
	if err := run(registering, "pool-other"); !apierrors.IsForbidden(err) {
		t.Fatalf("registering another VolumePool: %v, want Forbidden", err)
	}
	if err := run(kubeconfig, pool); !apierrors.IsForbidden(err) {
		t.Fatalf("the provider registering itself: %v, want Forbidden", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var code int
	go func() {
		defer close(done)
		code = start(runCtx, cfg)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(60 * time.Second):
			t.Error("the volumeprovider did not stop")
		}
	})
	running := func() {
		t.Helper()
		select {
		case <-done:
			t.Fatalf("the volumeprovider stopped: exit %d", code)
		default:
		}
	}

	eventually(t, "the record of the cells it knows", func() bool {
		running()
		known := &corev1.ConfigMap{}
		return c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.ProviderNamespace, Name: charttest.Release + "-known-cells"}, known) == nil && known.Data[providercell.KnownCellsKey] == "cells: []\n"
	})
	// A cell comes, and its API takes the provider by its certificate of the providers' CA.
	direct.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: inCell.Server, CABundle: inCell.CA}
	if err := c.Status().Update(ctx, direct); err != nil {
		t.Fatal(err)
	}
	there, err := inCell.Report(ctx, direct.UID, runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: pool, UID: installation}, "203.0.113.1")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the host of the cell ready", func() bool {
		running()
		return inCell.CellAgent.Get(ctx, client.ObjectKeyFromObject(there), there) == nil && meta.IsStatusConditionTrue(there.Status.Conditions, runtimev1alpha1.ConditionProviderReady)
	})
	eventually(t, "the VolumePool's status", func() bool {
		running()
		p := &storagev1alpha1.VolumePool{}
		return c.Get(ctx, client.ObjectKey{Name: pool}, p) == nil && len(p.Status.Conditions) > 0 && !p.Status.Capacity.Total.IsZero()
	})

	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "rbac-"}}
	if err := c.Create(ctx, nsObj); err != nil {
		t.Fatal(err)
	}
	ns := nsObj.Name
	class := &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: "rbac"}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: provisioner}}
	if err := c.Create(ctx, class); err != nil {
		t.Fatal(err)
	}
	// newVolume creates a Volume placed on the pool, as the volume
	// scheduler places it.
	newVolume := func(name string) *storagev1alpha1.Volume {
		t.Helper()
		vol := &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{storagev1alpha1.LabelVolumePool: pool}},
			Spec:       storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: class.Name}, Size: resource.MustParse("1Gi")},
		}
		if err := c.Create(ctx, vol); err != nil {
			t.Fatal(err)
		}
		place := storageac.Volume(name, ns).WithUID(vol.UID).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool)))
		if err := c.Status().Apply(ctx, place, client.FieldOwner("test-volume-scheduler"), client.ForceOwnership); err != nil {
			t.Fatal(err)
		}
		return vol
	}
	// ended has central let go of a grant that it gave a cell, once the cell has nothing
	// of it any more.
	ended := func(va *runtimev1alpha1.VolumeAttachment) {
		t.Helper()
		if err := c.Delete(ctx, va); err != nil {
			t.Fatal(err)
		}
		eventually(t, va.Name+" gone", func() bool {
			running()
			now := &runtimev1alpha1.VolumeAttachment{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(va), now); err != nil {
				return apierrors.IsNotFound(err)
			}
			if !controllerutil.ContainsFinalizer(now, storagev1alpha1.FinalizerVolumeProvider) && controllerutil.RemoveFinalizer(now, runtimev1alpha1.FinalizerDelegation) {
				_ = c.Update(ctx, now)
			}
			return false
		})
	}

	vol := newVolume("data")
	eventually(t, "the Volume Available", func() bool {
		running()
		return c.Get(ctx, client.ObjectKeyFromObject(vol), vol) == nil && vol.Status.Phase == storagev1alpha1.VolumePhaseAvailable
	})
	if err := c.Get(ctx, client.ObjectKey{Name: pool}, vp); err != nil {
		t.Fatal(err)
	}
	// What the cell does with it is in TestAHandoverRepeatsAFenceThatFailed.
	cellA := &movingCell{ref: runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}}
	va := (&moving{Client: c, t: t, ns: ns, vol: vol, pool: vp}).assign(cellA, 5, nil)
	// What central writes: the pool's report of the host.
	host := runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "h1-generation"}
	report := &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(cellA.ref.UID, host.UID, runtimev1alpha1.ProviderVolumePool, vp.UID),
			Labels: map[string]string{storagev1alpha1.LabelVolumePool: pool, runtimev1alpha1.LabelCell: cellA.ref.Name}},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: host, Addresses: []string{"192.0.2.1"},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: pool, UID: vp.UID}},
	}
	if err := c.Create(ctx, report); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the host's readiness report", func() bool {
		running()
		return c.Get(ctx, client.ObjectKeyFromObject(report), report) == nil && meta.IsStatusConditionTrue(report.Status.Conditions, runtimev1alpha1.ConditionReady)
	})
	lease := &coordinationv1.Lease{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: runtimev1alpha1.VolumeProviderLeaseName(pool)}, lease); err != nil {
		t.Fatalf("the provider Lease: %v", err)
	}
	ended(va)
	if err := c.Delete(ctx, vol); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the Volume gone", func() bool {
		running()
		return apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}))
	})

	// The finalizer apply of a reconcile whose cache still has an object
	// that is gone, as the ServiceAccount.
	restCfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	sa, err := client.New(restCfg, client.Options{Scheme: centraltest.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	deleted := newVolume("deleted")
	eventually(t, "the other Volume Available", func() bool {
		return c.Get(ctx, client.ObjectKeyFromObject(deleted), deleted) == nil && deleted.Status.Phase == storagev1alpha1.VolumePhaseAvailable
	})
	deletedVA := (&moving{Client: c, t: t, ns: ns, vol: deleted, pool: vp}).assign(cellA, va.Spec.Delegation.UpToEpoch+1, nil)
	ended(deletedVA)
	if err := c.Delete(ctx, deleted); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the other Volume gone", func() bool {
		return apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(deleted), &storagev1alpha1.Volume{}))
	})
	applies := map[string]func() error{
		"Volume": func() error {
			return sa.Apply(ctx, storageac.Volume(deleted.Name, ns).WithUID(deleted.UID).WithResourceVersion(deleted.ResourceVersion).
				WithFinalizers(storagev1alpha1.FinalizerVolumeProvider), client.FieldOwner(volumeprovider.FieldManager), client.ForceOwnership)
		},
		"VolumeAttachment": func() error {
			return sa.Apply(ctx, runtimeac.VolumeAttachment(deletedVA.Name, ns).WithUID(deletedVA.UID).WithResourceVersion(deletedVA.ResourceVersion).
				WithFinalizers(storagev1alpha1.FinalizerVolumeProvider), client.FieldOwner(volumeprovider.FieldManager), client.ForceOwnership)
		},
	}
	for kind, apply := range applies {
		err := apply()
		t.Logf("the finalizer apply to a deleted %s: %v", kind, err)
		if !gone(err) {
			t.Errorf("the finalizer apply to a deleted %s: %v; want the apiserver's answer for a gone object", kind, err)
		}
	}
	for _, o := range []client.Object{deletedVA, deleted} {
		if err := c.Get(ctx, client.ObjectKeyFromObject(o), o.DeepCopyObject().(client.Object)); !apierrors.IsNotFound(err) {
			t.Errorf("%s %s after the finalizer apply: %v; want it still gone", o.GetObjectKind().GroupVersionKind().Kind, o.GetName(), err)
		}
	}
	running()
}
