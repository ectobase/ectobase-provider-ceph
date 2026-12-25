// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	"github.com/ectobase/ectobase-provider-ceph/internal/centraltest"
	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// TestAHandoverRepeatsAFenceThatFailed: the host of a live migration's source does
// not know whether every write arrived, so only a Fence ends the source. That Fence
// fails at first. The backend keeps the doubt on record and answers every later
// Promote with RELEASE_UNSURE, and the volumeprovider, core's library as the binary
// runs it, asks for the Fence again until it is in effect. Before that the source
// writes on and the target may not write, and after it the other way round.
//
// Central and Ceph are real. The test plays the hosts, with librbd clients, and what
// central and the brokers write to the grants of a live migration. The deadline of the
// handover, which leads to a Fence too, is far off.
func TestAHandoverRepeatsAFenceThatFailed(t *testing.T) {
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
	registering, err := restConfig(impersonating(t, cen, register))
	if err != nil {
		t.Fatal(err)
	}
	refusesNothing(t)
	const pool, provisioner = rbacPool, "ceph-handover"
	if err := registerPool(ctx, registering, pool, provider.Name); err != nil {
		t.Fatal(err)
	}

	ceph, cell := cephtest.Shared(t), eritest.NewCell(t)
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: []string{"192.0.2.0/24"}}}
	if err := c.Create(ctx, cc); err != nil {
		t.Fatal(err)
	}
	// What the cell's broker publishes. The volumeprovider has no certificate for the cells
	// and connects to none.
	cc.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: "https://192.0.2.250:6443", CABundle: cell.CA()}
	if err := c.Status().Update(ctx, cc); err != nil {
		t.Fatal(err)
	}
	cellRef := &runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID}
	dir, err := os.MkdirTemp("/tmp", "vpl-") // unix socket paths are short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	cfg, err := parseFlags([]string{"--kubeconfig=" + impersonating(t, cen, provider), "--pool=" + pool, "--provisioner=" + provisioner,
		"--capacity=10Gi", "--resync-interval=1s", "--handover-deadline=1h",
		"--ceph-conf=" + ceph.ConfPath, "--ceph-keyring=" + ceph.KeyringPath, "--ceph-pool=" + ceph.Pool, "--client-range=127.64.0.0/10",
		"--state-dir=" + filepath.Join(dir, "state"), "--runtime-endpoint=unix://" + filepath.Join(dir, "rt.sock")})
	if err != nil {
		t.Fatal(err)
	}
	// The binary's parts (start), but for the address that fromLoopback puts in.
	if cfg.options.Config, err = restConfig(cfg.kubeconfig); err != nil {
		t.Fatal(err)
	}
	cfg.ceph.Log = slog.New(forbidden)
	cfg.findCells()
	rt, err := rbdruntime.New(cfg.ceph)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	conn, stopServing, err := serveRuntime(rt, cfg.runtimeEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stopServing)
	cfg.options.VolumeRuntime = fromLoopback{conn}
	library, err := volumeprovider.New(cfg.options)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- library.Start(runCtx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("the volumeprovider: %v", err)
			}
		case <-time.After(60 * time.Second):
			t.Error("the volumeprovider did not stop")
		}
	})

	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "handover-"}}
	if err := c.Create(ctx, nsObj); err != nil {
		t.Fatal(err)
	}
	ns := nsObj.Name
	class := &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: "live"}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: provisioner, LiveMigration: true}}
	if err := c.Create(ctx, class); err != nil {
		t.Fatal(err)
	}
	vol := &storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "data", Labels: map[string]string{storagev1alpha1.LabelVolumePool: pool}},
		Spec:       storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: class.Name}, Size: resource.MustParse("1Gi")},
	}
	if err := c.Create(ctx, vol); err != nil {
		t.Fatal(err)
	}
	if err := c.Status().Apply(ctx, storageac.Volume(vol.Name, ns).WithUID(vol.UID).WithStatus(storageac.VolumeStatus().
		WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool))), client.FieldOwner("test-volume-scheduler"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the Volume Available", func() bool {
		return c.Get(ctx, client.ObjectKeyFromObject(vol), vol) == nil && vol.Status.Phase == storagev1alpha1.VolumePhaseAvailable
	})
	vp := &storagev1alpha1.VolumePool{}
	if err := c.Get(ctx, client.ObjectKey{Name: pool}, vp); err != nil {
		t.Fatal(err)
	}

	// authorized is the grant of instance at epoch in mode, once its host has its
	// credential.
	authorized := func(instance string, epoch int64, mode runtimev1alpha1.GrantMode, host runtimev1alpha1.HostReference) *runtimev1alpha1.VolumeAttachment {
		t.Helper()
		report := &runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(cellRef.UID, host.UID, runtimev1alpha1.ProviderVolumePool, vp.UID),
				Labels: map[string]string{storagev1alpha1.LabelVolumePool: pool, runtimev1alpha1.LabelCell: cellRef.Name}},
			Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: host, Addresses: []string{"192.0.2.1"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: pool, UID: vp.UID}},
		}
		if err := c.Create(ctx, report); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the readiness of "+host.Name, func() bool {
			return c.Get(ctx, client.ObjectKeyFromObject(report), report) == nil && meta.IsStatusConditionTrue(report.Status.Conditions, runtimev1alpha1.ConditionReady)
		})
		uid, err := centraltest.EnsureInstance(ctx, c, ns, instance, cellRef)
		if err != nil {
			t.Fatal(err)
		}
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: instance + ".root", Labels: map[string]string{
				storagev1alpha1.LabelVolumePool: pool, storagev1alpha1.LabelVolumeUID: string(vol.UID),
				runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelMachineUID: "m-web",
			}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef: runtimev1alpha1.LocalObjectReference{Name: vol.Name}, InstanceName: instance, InstanceUID: uid, Volume: "root",
				Epoch: epoch, Mode: mode, CellRef: cellRef,
			},
		}
		if err := c.Create(ctx, va); err != nil {
			t.Fatal(err)
		}
		eventually(t, va.Name+" Ready", func() bool {
			return c.Get(ctx, client.ObjectKeyFromObject(va), va) == nil && va.Status.Phase == runtimev1alpha1.GrantPhaseReady
		})
		if err := c.Status().Apply(ctx, runtimeac.VolumeAttachment(va.Name, ns).WithUID(va.UID).WithStatus(
			runtimeac.VolumeAttachmentStatus().WithHostBinding(runtimeac.HostBinding().WithRevision(1).
				WithHostRef(runtimeac.HostReference().WithName(host.Name).WithUID(host.UID).WithGeneration(host.Generation)).
				WithInstanceUID(uid).WithMachineEpoch(epoch))),
			client.FieldOwner("test-broker"), client.ForceOwnership); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the credential of "+va.Name, func() bool {
			return c.Get(ctx, client.ObjectKeyFromObject(va), va) == nil && va.Status.Authorization != nil && len(va.Status.Authorization.Credential) > 0
		})
		return va
	}
	h1 := runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "h1-generation"}
	h2 := runtimev1alpha1.HostReference{Name: "h2", UID: "h2-uid", Generation: "h2-generation"}

	source := authorized("web.e1", 1, runtimev1alpha1.GrantModeActive, h1)
	sourceDisk := openDisk(t, tenant(t, source))
	if err := writeBlock(sourceDisk, 1, 'a'); err != nil {
		t.Fatalf("the source's write: %v", err)
	}
	target := authorized("web.e2", 2, runtimev1alpha1.GrantModeMigrationTarget, h2)
	targetIO := tenant(t, target)

	// Every Fence fails before it cut anybody off.
	var failed atomic.Int32
	reset := faults.Set("rbdruntime.cut.read", func() error {
		failed.Add(1)
		return status.Error(codes.Unavailable, "a fault of the test")
	})
	defer reset()

	// The source's host is in doubt, and central commits the migration.
	certFile, keyFile := cell.IssuePlugin(t, h1.Name, t.TempDir())
	say(t, c, source, certFile, keyFile, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE)
	target.Spec.Mode = runtimev1alpha1.GrantModeActive
	if err := c.Update(ctx, target); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a Fence that fails", func() bool { return failed.Load() > 0 })

	if err := writeBlock(sourceDisk, 1, 'b'); err != nil {
		t.Fatalf("the source's write, while no Fence is in effect: %v", err)
	}
	// Past librbd, which would wait for the image's lock.
	object := "rbd_data." + ceph.ImageID(t, string(vol.UID)) + ".0000000000000009"
	if err := targetIO.WriteFull(object, []byte("x")); !errors.Is(err, rados.ErrPermissionDenied) {
		t.Fatalf("the target's write, while no Fence is in effect: %v, want %v", err, rados.ErrPermissionDenied)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(target), target); err != nil {
		t.Fatal(err)
	}
	if target.Status.PromotedEpoch != 0 || target.Status.Handover != nil {
		t.Fatalf("the target's grant, while no Fence is in effect: promoted at %d, handover %+v", target.Status.PromotedEpoch, target.Status.Handover)
	}

	// Nothing but the library's own next pass asks for the Fence from here on.
	reset()
	eventually(t, "the target promoted, by a Fence that the volumeprovider asks for again", func() bool {
		return c.Get(ctx, client.ObjectKeyFromObject(target), target) == nil && target.Status.PromotedEpoch == target.Spec.Epoch
	})
	if got, want := target.Status.Handover, (runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced}); got == nil || *got != want {
		t.Fatalf("the handover: %+v, want %+v: fenced, and nobody vouched for its writes", got, want)
	}
	if err := writeBlock(sourceDisk, 1, 'c'); err == nil {
		t.Fatal("the source writes after the Fence")
	}
	// A new connection: the rights of one are those its user had when it began.
	targetDisk := openDisk(t, tenant(t, target))
	if err := writeBlock(targetDisk, 2, 'd'); err != nil {
		t.Fatalf("the target's write, once promoted: %v", err)
	}
	got := make([]byte, 2*testBlock)
	if _, err := targetDisk.ReadAt(got, testBlock); err != nil {
		t.Fatal(err)
	}
	if want := append(bytes.Repeat([]byte("b"), testBlock), bytes.Repeat([]byte("d"), testBlock)...); !bytes.Equal(got, want) {
		t.Fatalf("blocks 1 and 2 are of %q and %q, want the source's last write before the Fence, and the target's", got[0], got[testBlock])
	}
}

// fromLoopback has each host connect from 127.0.0.1, where the OSDs see the clients of
// a test come from. A credential is good only from the address of its host, and central
// takes no loopback address in the report of one.
type fromLoopback struct{ grpc.ClientConnInterface }

func (c fromLoopback) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if req, ok := args.(*volumeruntimev1alpha1.AuthorizeHostRequest); ok {
		req = proto.CloneOf(req)
		req.Addresses = []string{"127.0.0.1"}
		args = req
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// say puts what the host of va says of it on va, as the host does and the brokers
// carry it.
func say(t *testing.T, c client.Client, va *runtimev1alpha1.VolumeAttachment, certFile, keyFile string, outcome corev1alpha1.ReleaseOutcome) {
	t.Helper()
	cert, err := os.ReadFile(certFile)
	if err != nil {
		t.Fatal(err)
	}
	key, err := os.ReadFile(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := statement.NewSigner(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	host, revision := va.Status.HostBinding.HostRef, va.Status.HostBinding.Revision
	signed, err := signer.Sign(&corev1alpha1.ReleaseStatement{AttachmentId: string(va.UID), VolumeId: va.Labels[storagev1alpha1.LabelVolumeUID],
		Epoch: va.Spec.Epoch, BindingRevision: revision, Host: &corev1alpha1.HostIncarnation{Name: host.Name, Uid: string(host.UID), Generation: host.Generation},
		Outcome: outcome, Settled: true, NoClientLeft: true, BootId: "test"})
	if err != nil {
		t.Fatal(err)
	}
	text, err := statement.Encode(signed)
	if err != nil {
		t.Fatal(err)
	}
	with := va.DeepCopy()
	metav1.SetMetaDataAnnotation(&with.ObjectMeta, runtimev1alpha1.ReleaseStatementKey(revision), text)
	if err := c.Patch(t.Context(), with, client.MergeFrom(va)); err != nil {
		t.Fatal(err)
	}
}

// tenant connects with va's credential, to its volume.
func tenant(t *testing.T, va *runtimev1alpha1.VolumeAttachment) *rados.IOContext {
	t.Helper()
	ceph := cephtest.Shared(t)
	conn, err := ceph.ConnectWith(string(va.Status.Authorization.Credential))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	ioctx, err := conn.OpenIOContext(ceph.Pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ioctx.Destroy)
	ioctx.SetNamespace(va.Labels[storagev1alpha1.LabelVolumeUID])
	return ioctx
}

func openDisk(t *testing.T, ioctx *rados.IOContext) *rbd.Image {
	t.Helper()
	img, err := rbd.OpenImage(ioctx, rbdruntime.ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	return img
}

const testBlock = 4096

// writeBlock fills block n of img with b, within a bound: the write of a client that
// is cut off fails or hangs.
func writeBlock(img *rbd.Image, n int64, b byte) error {
	done := make(chan error, 1)
	go func() {
		_, err := img.WriteAt(bytes.Repeat([]byte{b}, testBlock), n*testBlock)
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		return errors.New("the write hangs")
	}
}
