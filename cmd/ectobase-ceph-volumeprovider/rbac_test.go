// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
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

// applyChartRBAC creates the chart's volumeprovider ServiceAccount (in the
// providers' namespace) and the roles and bindings it renders for it, and
// returns the ServiceAccount: its user and its identity.
func applyChartRBAC(t *testing.T, c client.Client) (string, storagev1alpha1.ProviderIdentityReference) {
	t.Helper()
	ctx := t.Context()
	for _, name := range []string{charttest.Namespace, runtimev1alpha1.ProviderNamespace} {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if err := c.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
	objs := charttest.Render(t, chart, "--set-json",
		`volumePools=[{"name":"a","cephConfSecret":"c","keyringSecret":"k","flags":{"pool":"p","provisioner":"x","capacity":"1Gi","ceph-pool":"rbd"}}]`)
	var sa string
	var id storagev1alpha1.ProviderIdentityReference
	for _, o := range objs {
		switch o.GetKind() {
		case "ServiceAccount", "ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding":
		default:
			continue
		}
		if !strings.Contains(o.GetName(), "volumeprovider") {
			continue
		}
		if err := c.Create(ctx, o); err != nil {
			t.Fatalf("creating %s %s: %v", o.GetKind(), o.GetName(), err)
		}
		if o.GetKind() == "ServiceAccount" {
			sa = "system:serviceaccount:" + o.GetNamespace() + ":" + o.GetName()
			id = storagev1alpha1.ProviderIdentityReference{Name: o.GetName(), UID: o.GetUID()}
		}
	}
	if sa == "" {
		t.Fatal("the chart renders no volumeprovider ServiceAccount")
	}
	return sa, id
}

// impersonating writes a kubeconfig of central that acts as user, of uid.
func impersonating(t *testing.T, cen *centraltest.Central, user string, uid types.UID) string {
	t.Helper()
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
// ServiceAccount (its UID too) and only the chart's roles, against central
// and the Ceph test cluster. It refuses to start until its VolumePool
// exists and registers that identity; then it reports its pool, creates a
// Volume and publishes a grant, unpublishes and deletes them, and no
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
	user, identity := applyChartRBAC(t, c)
	kubeconfig := impersonating(t, cen, user, identity.UID)

	forbidden := refusals{Handler: slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}), n: new(atomic.Int32)}
	log := logr.FromSlogHandler(forbidden)
	ctrl.SetLogger(log)
	klog.SetLogger(log)
	t.Cleanup(func() {
		if n := forbidden.n.Load(); n > 0 {
			t.Errorf("the volumeprovider logged %d requests its RBAC forbids", n)
		}
	})

	ceph := cephtest.Shared(t)
	dir, err := os.MkdirTemp("/tmp", "vpl-") // unix socket paths are short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	const pool, provisioner = "pool-rbac", "ceph-rbac"
	cfg, err := parseFlags([]string{"--kubeconfig=" + kubeconfig, "--pool=" + pool, "--provisioner=" + provisioner,
		"--capacity=10Gi", "--resync-interval=1s", "--leader-election-namespace=" + charttest.Namespace,
		"--ceph-conf=" + ceph.ConfPath, "--ceph-keyring=" + ceph.KeyringPath, "--ceph-pool=" + ceph.Pool,
		"--state-dir=" + filepath.Join(dir, "state"), "--runtime-endpoint=unix://" + filepath.Join(dir, "rt.sock")})
	if err != nil {
		t.Fatal(err)
	}

	// The provider never creates its pool: it refuses to start while the
	// pool is missing, unregistered, or registers another identity.
	if code := start(ctx, cfg); code != 1 {
		t.Fatalf("start without the VolumePool: exit %d, want 1", code)
	}
	unregistered := *cfg
	unregistered.options.Pool = "pool-unregistered"
	if err := c.Create(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: unregistered.options.Pool}}); err != nil {
		t.Fatal(err)
	}
	if code := start(ctx, &unregistered); code != 1 {
		t.Fatalf("start with no identity registered: exit %d, want 1", code)
	}
	// An operator registers the identity as it creates the pool: an update
	// of a pool created bare would not be tracked in its managed fields
	// (no field manager owns a bare object's fields until its first apply),
	// and the provider's first apply of its labels would then take
	// spec.identityRef along, which central refuses.
	vp := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: pool},
		Spec: storagev1alpha1.VolumePoolSpec{IdentityRef: &storagev1alpha1.ProviderIdentityReference{Name: identity.Name, UID: "another-uid"}}}
	if err := c.Create(ctx, vp); err != nil {
		t.Fatal(err)
	}
	if code := start(ctx, cfg); code != 1 {
		t.Fatalf("start with another identity registered: exit %d, want 1", code)
	}
	vp.Spec.IdentityRef = &identity
	if err := c.Update(ctx, vp); err != nil {
		t.Fatal(err)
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
	// cellA is the ComputeCell the instance and its grants are committed to.
	cellA := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}
	newGrant := func(vol *storagev1alpha1.Volume, name string) *runtimev1alpha1.VolumeAttachment {
		t.Helper()
		instance, err := centraltest.EnsureInstance(ctx, c, ns, "web.e1", cellA)
		if err != nil {
			t.Fatal(err)
		}
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{
				storagev1alpha1.LabelVolumePool: pool, storagev1alpha1.LabelVolumeUID: string(vol.UID),
				runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelMachineUID: "m-web",
			}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef: runtimev1alpha1.LocalObjectReference{Name: vol.Name}, InstanceName: "web.e1", InstanceUID: instance, Volume: "root",
				Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, CellRef: cellA,
			},
		}
		if err := c.Create(ctx, va); err != nil {
			t.Fatal(err)
		}
		return va
	}

	vol := newVolume("data")
	eventually(t, "the Volume Available", func() bool {
		running()
		return c.Get(ctx, client.ObjectKeyFromObject(vol), vol) == nil && vol.Status.Phase == storagev1alpha1.VolumePhaseAvailable
	})
	va := newGrant(vol, "web.e1.root")
	eventually(t, "the grant Ready", func() bool {
		running()
		return c.Get(ctx, client.ObjectKeyFromObject(va), va) == nil && va.Status.Phase == runtimev1alpha1.GrantPhaseReady
	})
	if err := c.Delete(ctx, va); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the grant gone", func() bool {
		running()
		return apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(va), &runtimev1alpha1.VolumeAttachment{}))
	})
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
	deletedVA := newGrant(deleted, "web.e1.deleted")
	for _, o := range []client.Object{deletedVA, deleted} {
		if err := c.Delete(ctx, o); err != nil {
			t.Fatal(err)
		}
		eventually(t, o.GetName()+" gone", func() bool {
			return apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(o), o.DeepCopyObject().(client.Object)))
		})
	}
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
