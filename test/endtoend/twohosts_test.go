// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package endtoend

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/blockio"
	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/krbdplugin"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

const (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
)

// host is one host's VolumePlugin, with its own state directory.
type host struct {
	name string
	vn   volumepluginv1alpha1.VolumePluginClient
}

func newHost(t *testing.T, name string) *host {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "e2e-"+name+"-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	node, err := krbdplugin.New(krbdplugin.Options{StateDir: dir, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	return &host{name: name, vn: volumepluginv1alpha1.NewVolumePluginClient(eritest.Serve(t, node.Register))}
}

// attachment is a published and staged attachment, with its block device
// open.
type attachment struct {
	id    string
	vol   string
	epoch int64
	host  *host
	conn  *corev1alpha1.VolumeConnection
	disk  *blockio.Device
}

func (a *attachment) write(t *testing.T, what string, b []byte, off int64) {
	t.Helper()
	if _, err := a.disk.WriteAt(b, off); err != nil {
		t.Fatalf("%s: %s's write: %v", what, a.host.name, err)
	}
	if err := a.disk.Flush(); err != nil {
		t.Fatalf("%s: %s's flush: %v", what, a.host.name, err)
	}
}

func (a *attachment) read(t *testing.T, what string, off int64, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	if _, err := a.disk.ReadAt(got, off); err != nil {
		t.Fatalf("%s: %s's read: %v", what, a.host.name, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s: %s reads other bytes", what, a.host.name)
	}
}

// TestTwoHostsMigrateAndRecover runs a volume across two hosts, each with
// its own VolumePlugin: a live migration's dual hold, both kernel clients writing
// the image in turn (its exclusive lock passing between them), Promote on
// the backend and on the target's node, a Fence of the source's epoch that
// cuts the source's kernel client off while the target goes on, and the volume
// staged again, at epoch 3, on the first host.
func TestTwoHostsMigrateAndRecover(t *testing.T) {
	c := cephtest.Shared(t)
	ctx := t.Context()
	rt, err := rbdruntime.New(rbdruntime.Config{
		ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(),
		PlainHTTPRegistries: []string{registry.Host}, Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
	hostA, hostB := newHost(t, "host-a"), newHost(t, "host-b")

	vol := id("vol")
	if _, err := vr.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: vol, SizeBytes: 64 << 20}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = vr.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
	})
	attach := func(h *host, epoch int64, mode corev1alpha1.GrantMode) *attachment {
		t.Helper()
		a := &attachment{id: id("att"), vol: vol, epoch: epoch, host: h}
		t.Cleanup(func() {
			_, _ = vr.Unpublish(context.Background(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: a.id, VolumeId: vol, Epoch: epoch})
		})
		pub, err := vr.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: a.id, VolumeId: vol, Epoch: epoch, Mode: mode})
		if err != nil {
			t.Fatalf("Publish at epoch %d: %v", epoch, err)
		}
		a.conn = pub.GetConnection()
		t.Cleanup(func() { a.unstage(t) })
		st, err := h.vn.Stage(ctx, &volumepluginv1alpha1.StageRequest{AttachmentId: a.id, VolumeId: vol, Epoch: epoch, Mode: mode, Connection: a.conn})
		if err != nil {
			t.Fatalf("Stage on %s at epoch %d: %v", h.name, epoch, err)
		}
		if a.disk, err = blockio.Open(st.GetDevice().GetBlockPath(), false); err != nil {
			t.Fatal(err)
		}
		return a
	}
	promote := func(a *attachment) {
		t.Helper()
		if _, err := vr.Promote(ctx, &volumeruntimev1alpha1.PromoteRequest{AttachmentId: a.id, VolumeId: vol, Epoch: a.epoch}); err != nil {
			t.Fatalf("Promote on the backend: %v", err)
		}
		if _, err := a.host.vn.Promote(ctx, &volumepluginv1alpha1.PromoteRequest{AttachmentId: a.id, VolumeId: vol, Epoch: a.epoch}); err != nil {
			t.Fatalf("Promote on %s: %v", a.host.name, err)
		}
	}
	block := func(seed uint64) []byte { return ocitest.Pattern(64<<10, seed) }

	// The source runs on host A.
	src := attach(hostA, 1, active)
	src.write(t, "the source alone", block(1), 0)

	// The migration's dual hold: the target on host B reads what the
	// source wrote, and both write in turn.
	dst := attach(hostB, 2, target)
	dst.read(t, "the dual hold", 0, block(1))
	dst.write(t, "the dual hold", block(2), 1<<20)
	src.write(t, "the dual hold", block(3), 2<<20)
	dst.read(t, "the dual hold", 2<<20, block(3))
	src.read(t, "the dual hold", 1<<20, block(2))

	// The migration ends on host B; host A's source is fenced, as when
	// host A is lost, while it still holds the image's lock (its write was
	// the last).
	promote(dst)
	if _, err := vr.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: 1, Reason: "host A lost"}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.disk.ReadAt(make([]byte, 4096), 0); err == nil {
		t.Fatal("host A's fenced kernel client still reads")
	}
	if c.UserExists(t, rbdconn.User(src.id)) {
		t.Fatal("the fenced attachment's user still exists")
	}
	start := time.Now()
	dst.write(t, "after the fence", block(4), 0)
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("host B waited %v for the fenced source's lock", d)
	}
	dst.read(t, "after the fence", 1<<20, block(2))

	// Host A's staging is cleaned up, and the volume comes back to it at
	// epoch 3, as a migration target of host B's.
	src.unstage(t)
	back := attach(hostA, 3, target)
	back.read(t, "staged again at epoch 3", 0, block(4))
	back.read(t, "staged again at epoch 3", 2<<20, block(3))
	back.write(t, "staged again at epoch 3", block(5), 3<<20)
	dst.read(t, "staged again at epoch 3", 3<<20, block(5))
	promote(back)
	dst.unstage(t)
	back.write(t, "the target alone", block(6), 0)
	back.read(t, "the target alone", 0, block(6))
}

// unstage closes the device and unstages the attachment; again, it does
// nothing.
func (a *attachment) unstage(t *testing.T) {
	t.Helper()
	if a.disk == nil {
		return
	}
	_ = a.disk.Close()
	a.disk = nil
	if _, err := a.host.vn.Unstage(context.Background(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: a.id, VolumeId: a.vol, Epoch: a.epoch}); err != nil {
		t.Errorf("Unstage on %s: %v", a.host.name, err)
	}
}
