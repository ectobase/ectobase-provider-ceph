// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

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
	"github.com/ectobase/ectobase-provider-ceph/internal/charttest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// moving is a volume of a Machine that moves live. Central and Ceph are real, and the
// volumeprovider is core's library as the binary runs it. The test plays the hosts, with
// librbd clients, and what central's controllers, the cells' and the brokers write.
type moving struct {
	client.Client // central's
	t             *testing.T
	ns            string
	vol           *storagev1alpha1.Volume
	pool          *storagev1alpha1.VolumePool
	cells         []*movingCell
}

// movingCell is a cell of a moving volume. Its hosts are at address.
type movingCell struct {
	client.Client // its API's, or nil if the provider does not serve it
	cfg           *rest.Config
	ref           runtimev1alpha1.CellObjectReference
	ca            *eritest.Cell
	address       string
}

// newMoving returns an Available volume, with the volumeprovider running for central and the
// cells: cell-a and cell-b, or, if they are not served, cell-a, which does not answer.
func newMoving(t *testing.T, provisioner string, served bool) *moving {
	t.Helper()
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
	m, ctx := &moving{Client: cen.Client, t: t}, t.Context()
	provider, register := applyChartRBAC(t, m)
	registering, err := restConfig(impersonating(t, cen, register))
	if err != nil {
		t.Fatal(err)
	}
	refusesNothing(t)
	const pool = rbacPool
	if err := registerPool(ctx, registering, pool, provider.Name); err != nil {
		t.Fatal(err)
	}
	m.cells = append(m.cells, m.newCell("cell-a", 1, served))
	if served {
		m.cells = append(m.cells, m.newCell("cell-b", 2, served))
	}

	ceph := cephtest.Shared(t)
	dir, err := os.MkdirTemp("/tmp", "vpl-") // unix socket paths are short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	certificate := t.TempDir()
	eritest.NewCell(t).IssuePlugin(t, "any", certificate) // Wrap has the one of each cell
	args := []string{"--kubeconfig=" + impersonating(t, cen, provider), "--pool=" + pool, "--provisioner=" + provisioner,
		"--capacity=10Gi", "--resync-interval=1s", "--handover-deadline=1h",
		"--ceph-conf=" + ceph.ConfPath, "--ceph-keyring=" + ceph.KeyringPath, "--ceph-pool=" + ceph.Pool, "--client-range=127.64.0.0/10",
		"--state-dir=" + filepath.Join(dir, "state"), "--runtime-endpoint=unix://" + filepath.Join(dir, "rt.sock"),
		"--cell-certificate-dir=" + certificate, "--known-cells=" + t.TempDir(),
		"--known-cells-configmap=" + runtimev1alpha1.ProviderNamespace + "/" + charttest.Release + "-known-cells"}
	cfg, err := parseFlags(args)
	if err != nil {
		t.Fatal(err)
	}
	// No CA of the test's API servers is the providers': each has a certificate of its own.
	cfg.cells.Wrap = func(cell string, to *rest.Config) {
		for _, s := range m.cells {
			if s.ref.Name == cell && s.cfg != nil {
				to.CertFile, to.KeyFile, to.CertData, to.KeyData = "", "", s.cfg.CertData, s.cfg.KeyData
			}
		}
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
	m.create(m, nsObj)
	m.ns = nsObj.Name
	for _, s := range m.cells {
		if s.Client != nil {
			m.create(s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: m.ns}})
		}
	}
	class := &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: "live"}, Spec: storagev1alpha1.VolumeClassSpec{Provisioner: provisioner, LiveMigration: true}}
	m.create(m, class)
	m.vol = &storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: "data", Labels: map[string]string{storagev1alpha1.LabelVolumePool: pool}},
		Spec:       storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: class.Name}, Size: resource.MustParse("1Gi")},
	}
	m.create(m, m.vol)
	if err := m.Status().Apply(ctx, storageac.Volume(m.vol.Name, m.ns).WithUID(m.vol.UID).WithStatus(storageac.VolumeStatus().
		WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool))), client.FieldOwner("test-volume-scheduler"), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the Volume Available", func() bool {
		return m.Get(ctx, client.ObjectKeyFromObject(m.vol), m.vol) == nil && m.vol.Status.Phase == storagev1alpha1.VolumePhaseAvailable
	})
	m.pool = &storagev1alpha1.VolumePool{}
	if err := m.Get(ctx, client.ObjectKey{Name: pool}, m.pool); err != nil {
		t.Fatal(err)
	}
	return m
}

// newCell registers a cell in central, with what its broker publishes. If it is not served,
// nothing is at its address.
func (m *moving) newCell(name string, n int, served bool) *movingCell {
	m.t.Helper()
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: []string{fmt.Sprintf("192.0.2.%d/32", n)}}}
	m.create(m, cc)
	s := &movingCell{ref: runtimev1alpha1.CellObjectReference{Name: name, UID: cc.UID}, ca: eritest.NewCell(m.t), address: fmt.Sprintf("192.0.2.%d", n)}
	cc.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: "https://192.0.2.250:6443", CABundle: s.ca.CA()}
	if served {
		s.Client, s.cfg = centraltest.StartSite(m.t, s.ref)
		cc.Status.Endpoint.Server, cc.Status.Endpoint.CABundle = strings.TrimSuffix(s.cfg.Host, "/"), slices.Concat(s.cfg.CAData, s.ca.CA())
	}
	if err := m.Status().Update(m.t.Context(), cc); err != nil {
		m.t.Fatal(err)
	}
	return s
}

func (m *moving) create(c client.Client, obj client.Object) {
	m.t.Helper()
	if err := c.Create(m.t.Context(), obj); err != nil {
		m.t.Fatalf("creating %T %s: %v", obj, obj.GetName(), err)
	}
}

// eventually waits until va, in the API of c, is as cond has it.
func (m *moving) eventually(c client.Client, va *runtimev1alpha1.VolumeAttachment, what string, cond func() bool) {
	m.t.Helper()
	defer func() {
		if m.t.Failed() {
			m.t.Logf("%s: %+v", va.Name, va.Status)
		}
	}()
	eventually(m.t, what+" of "+va.Name, func() bool {
		return c.Get(m.t.Context(), client.ObjectKeyFromObject(va), va) == nil && cond()
	})
}

// authorized creates va, a grant for host of cell s, in the API of c, and returns once the
// host has its credential.
func (m *moving) authorized(c client.Client, s *movingCell, va *runtimev1alpha1.VolumeAttachment, host string) *runtimev1alpha1.VolumeAttachment {
	m.t.Helper()
	ref := runtimev1alpha1.HostReference{Name: host, UID: types.UID(host + "-uid"), Generation: host + "-generation"}
	m.create(c, &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(s.ref.UID, ref.UID, runtimev1alpha1.ProviderVolumePool, m.pool.UID),
			Labels: map[string]string{storagev1alpha1.LabelVolumePool: m.pool.Name, runtimev1alpha1.LabelCell: s.ref.Name}},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: ref, Addresses: []string{s.address},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: m.pool.Name, UID: m.pool.UID}},
	})
	va.Namespace, va.Spec.CellRef, va.Spec.Volume, va.Spec.VolumeRef.Name = m.ns, &s.ref, "root", m.vol.Name
	metav1.SetMetaDataLabel(&va.ObjectMeta, storagev1alpha1.LabelVolumePool, m.pool.Name)
	metav1.SetMetaDataLabel(&va.ObjectMeta, storagev1alpha1.LabelVolumeUID, string(m.vol.UID))
	metav1.SetMetaDataLabel(&va.ObjectMeta, runtimev1alpha1.LabelMachine, "web")
	metav1.SetMetaDataLabel(&va.ObjectMeta, runtimev1alpha1.LabelMachineUID, "m-web")
	m.create(c, va)
	m.eventually(c, va, "the readiness", func() bool { return va.Status.Phase == runtimev1alpha1.GrantPhaseReady })
	if err := c.Status().Apply(m.t.Context(), runtimeac.VolumeAttachment(va.Name, m.ns).WithUID(va.UID).WithStatus(
		runtimeac.VolumeAttachmentStatus().WithHostBinding(runtimeac.HostBinding().WithRevision(1).
			WithHostRef(runtimeac.HostReference().WithName(ref.Name).WithUID(ref.UID).WithGeneration(ref.Generation)).
			WithInstanceUID(va.Spec.InstanceUID).WithMachineEpoch(va.Spec.Epoch))),
		client.FieldOwner("test-broker"), client.ForceOwnership); err != nil {
		m.t.Fatal(err)
	}
	m.eventually(c, va, "the credential", func() bool { return va.Status.Authorization != nil && len(va.Status.Authorization.Credential) > 0 })
	return va
}

// handsOver has the target's grant become Active while every Fence fails, once inDoubt has
// said that source's host is not sure of its writes. Before a Fence is in effect the
// source writes on and the target may not write, and afterwards it is the other way
// round. Nothing but the library's own next passes asks for the Fence that takes effect.
func (m *moving) handsOver(source, target *runtimev1alpha1.VolumeAttachment, at client.Client, inDoubt func()) {
	t, ctx := m.t, m.t.Context()
	t.Helper()
	sourceDisk, targetIO := openDisk(t, tenant(t, source)), tenant(t, target)
	if err := writeBlock(sourceDisk, 1, 'a'); err != nil {
		t.Fatalf("the source's write: %v", err)
	}

	// Every Fence fails before it cut anybody off.
	var failed atomic.Int32
	reset := faults.Set("rbdruntime.cut.read", func() error {
		failed.Add(1)
		return status.Error(codes.Unavailable, "a fault of the test")
	})
	defer reset()
	inDoubt()
	// The volumeprovider writes the grant's status meanwhile.
	eventually(t, "the target's grant Active", func() bool {
		if err := at.Get(ctx, client.ObjectKeyFromObject(target), target); err != nil {
			t.Fatal(err)
		}
		target.Spec.Mode = runtimev1alpha1.GrantModeActive
		err := at.Update(ctx, target)
		if err != nil && !apierrors.IsConflict(err) {
			t.Fatal(err)
		}
		return err == nil
	})
	// More than one: each is a repetition of the one before.
	eventually(t, "a Fence that fails again", func() bool { return failed.Load() > 1 })

	if err := writeBlock(sourceDisk, 1, 'b'); err != nil {
		t.Fatalf("the source's write, while no Fence is in effect: %v", err)
	}
	// Past librbd, which would wait for the image's lock.
	object := "rbd_data." + cephtest.Shared(t).ImageID(t, string(m.vol.UID)) + ".0000000000000009"
	if err := targetIO.WriteFull(object, []byte("x")); !errors.Is(err, rados.ErrPermissionDenied) {
		t.Fatalf("the target's write, while no Fence is in effect: %v, want %v", err, rados.ErrPermissionDenied)
	}
	if err := at.Get(ctx, client.ObjectKeyFromObject(target), target); err != nil {
		t.Fatal(err)
	}
	if target.Status.PromotedEpoch != 0 || target.Status.Handover != nil {
		t.Fatalf("the target's grant, while no Fence is in effect: promoted at %d, handover %+v", target.Status.PromotedEpoch, target.Status.Handover)
	}

	reset()
	m.eventually(at, target, "the promotion, by a Fence that is asked for again,", func() bool { return target.Status.PromotedEpoch == target.Spec.Epoch })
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

// TestAHandoverRepeatsAFenceThatFailed: the host of a live migration's source does not
// know whether every write arrived, so only a Fence ends the source. That Fence fails at
// first. The backend keeps the doubt on record and answers every later Promote with
// RELEASE_UNSURE, and the volumeprovider asks for the Fence again until it is in effect.
// The deadline of the handover, which leads to a Fence too, is far off.
func TestAHandoverRepeatsAFenceThatFailed(t *testing.T) {
	m := newMoving(t, "ceph-handover", false)
	cell := m.cells[0]
	grant := func(epoch int64, mode runtimev1alpha1.GrantMode, host string) *runtimev1alpha1.VolumeAttachment {
		t.Helper()
		instance := fmt.Sprintf("web.e%d", epoch)
		uid, err := centraltest.EnsureInstance(t.Context(), m, m.ns, instance, &cell.ref)
		if err != nil {
			t.Fatal(err)
		}
		return m.authorized(m, cell, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: instance + ".root"},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{InstanceName: instance, InstanceUID: uid, Epoch: epoch, Mode: mode}}, host)
	}
	source := grant(1, runtimev1alpha1.GrantModeActive, "h1")
	target := grant(2, runtimev1alpha1.GrantModeMigrationTarget, "h2")
	m.handsOver(source, target, m, func() { m.unsure(m, cell, source) })
}

// TestAHandoverToAnotherCellRepeatsAFenceThatFailed: the same for a Machine that moves live
// from cell-a to cell-b, both of which have it from central by delegation. Here the
// target's side fences nobody: the source may still go on in its cell. cell-a makes the
// Fence, once its volumeprovider says that the host is not sure. It fails at first, and
// cell-b's Promote is refused until it is in effect.
func TestAHandoverToAnotherCellRepeatsAFenceThatFailed(t *testing.T) {
	m := newMoving(t, "ceph-between-cells", true)
	a, b := m.cells[0], m.cells[1]
	from := m.assign(a, 5, nil)
	to := m.assign(b, from.Spec.Delegation.UpToEpoch+1, from)
	source := m.execute(a, from, runtimev1alpha1.GrantModeActive, "h1")
	target := m.execute(b, to, runtimev1alpha1.GrantModeMigrationTarget, "h2")
	fence := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: source.Spec.InstanceName},
		Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, Epoch: source.Spec.Epoch, Reason: runtimev1alpha1.FenceReasonReleaseUnsure,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: from.Spec.InstanceName, UID: from.Spec.InstanceUID},
			Volumes:       []runtimev1alpha1.FenceVolume{{VolumeUID: m.vol.UID, Pool: m.pool.Name, UpToEpoch: source.Spec.Epoch}},
			Enforcers:     []string{runtimev1alpha1.VolumePoolEnforcer(m.pool.Name)}}}
	m.handsOver(source, target, b, func() {
		m.unsure(a, a, source)
		if err := a.Delete(t.Context(), source); err != nil {
			t.Fatal(err)
		}
		// Its host has no part of it any more.
		eventually(t, "the host off the source", func() bool {
			if err := a.Get(t.Context(), client.ObjectKeyFromObject(source), source); err != nil {
				t.Fatal(err)
			}
			controllerutil.RemoveFinalizer(source, runtimev1alpha1.FinalizerComputelet)
			return a.Update(t.Context(), source) == nil
		})
		m.eventually(a, source, "the doubt", func() bool {
			c := meta.FindStatusCondition(source.Status.Conditions, runtimev1alpha1.ConditionReady)
			return c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonReleaseUnsure
		})
		m.create(a, fence)
	})
	eventually(t, "the Fence in cell-a", func() bool {
		return a.Get(t.Context(), client.ObjectKeyFromObject(fence), fence) == nil && runtimev1alpha1.Enforced(fence, fence.Spec.Enforcers[0])
	})
}

// assign has central give cell s the Machine and its volume from epoch on, beside the cell
// that has it by the grant from, if there is one. It returns central's grant, which the
// backend has on record.
func (m *moving) assign(s *movingCell, epoch int64, from *runtimev1alpha1.VolumeAttachment) *runtimev1alpha1.VolumeAttachment {
	m.t.Helper()
	upTo := func() *runtimev1alpha1.EpochDelegation {
		return &runtimev1alpha1.EpochDelegation{UpToEpoch: epoch + runtimev1alpha1.DelegatedEpochs}
	}
	asg := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: fmt.Sprintf("web.e%d", epoch), Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, Epoch: epoch,
			Role: runtimev1alpha1.RoleAssignment, CellRef: &s.ref, Delegation: upTo(), Class: runtimev1alpha1.InstanceClass{Name: "small"}}}
	va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: m.ns, Name: asg.Name + ".root",
		Finalizers: []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation},
		Labels:     map[string]string{storagev1alpha1.LabelVolumePool: m.pool.Name, storagev1alpha1.LabelVolumeUID: string(m.vol.UID), runtimev1alpha1.LabelMachineUID: "m-web"}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: m.vol.Name}, InstanceName: asg.Name,
			Volume: "root", CellRef: &s.ref, Epoch: epoch, Mode: runtimev1alpha1.GrantModeActive, Delegation: upTo()}}
	if from != nil {
		asg.Spec.MigrationGroup, asg.Spec.Migration = "g1", &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
		asg.Spec.Delegation.From = &runtimev1alpha1.DelegationSource{AssignmentUID: from.Spec.InstanceUID}
		va.Spec.Delegation.From = &runtimev1alpha1.DelegationSource{AssignmentUID: from.Spec.InstanceUID, GrantUID: from.UID}
	}
	m.create(m, asg)
	asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive, Subjects: &runtimev1alpha1.DelegatedSubjects{
		Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: m.vol.UID, Pool: m.pool.Name, UpToEpoch: va.Spec.Delegation.UpToEpoch}}}}
	if err := m.Status().Update(m.t.Context(), asg); err != nil {
		m.t.Fatal(err)
	}
	va.Spec.InstanceUID = asg.UID
	m.create(m, va)
	m.eventually(m, va, "the delegation", func() bool {
		return meta.IsStatusConditionTrue(va.Status.Conditions, runtimev1alpha1.ConditionDelegated)
	})
	return va
}

// execute has cell s run the first epoch of what base gave it on host, and returns its
// grant.
func (m *moving) execute(s *movingCell, base *runtimev1alpha1.VolumeAttachment, mode runtimev1alpha1.GrantMode, host string) *runtimev1alpha1.VolumeAttachment {
	m.t.Helper()
	epoch := base.Spec.Epoch + 1
	instance := fmt.Sprintf("web.e%d", epoch)
	ref := &runtimev1alpha1.GrantAssignmentReference{Name: base.Spec.InstanceName, UID: base.Spec.InstanceUID, GrantUID: base.UID}
	if from := base.Spec.Delegation.From; from != nil {
		ref.FromGrantUID = from.GrantUID
	}
	return m.authorized(s, s, &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: instance + ".root", Finalizers: []string{storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerComputelet, runtimev1alpha1.FinalizerDelegation},
			Labels: map[string]string{runtimev1alpha1.LabelHost: host}, Annotations: map[string]string{runtimev1alpha1.AnnotationHostUID: host + "-uid"}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{InstanceName: instance, InstanceUID: types.UID("i-" + instance), Epoch: epoch, Mode: mode, AssignmentRef: ref,
			StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: m.pool.Name, UID: m.pool.UID}}}, host)
}

// unsure has the host of va, in cell s, say that it let go and is not sure of its writes.
func (m *moving) unsure(c client.Client, s *movingCell, va *runtimev1alpha1.VolumeAttachment) {
	m.t.Helper()
	certFile, keyFile := s.ca.IssuePlugin(m.t, va.Status.HostBinding.HostRef.Name, m.t.TempDir())
	say(m.t, c, va, certFile, keyFile, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE)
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
	signed, err := signer.Sign(&corev1alpha1.ReleaseStatement{AttachmentId: va.BackendAttachmentID(), VolumeId: va.Labels[storagev1alpha1.LabelVolumeUID],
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
