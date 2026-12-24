// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/ceph/go-ceph/rbd"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// cutKernel drops what this host's kernel sends to Ceph, and nothing of the
// processes here, so not the provider's. The function that it returns ends that.
func cutKernel(t *testing.T) (heal func()) {
	t.Helper()
	nft := func(rules string) {
		cmd := exec.Command("nft", "-f", "-")
		cmd.Stdin = strings.NewReader(rules)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("nft: %v (%s)", err, out)
		}
	}
	// The kernel's own sockets belong to no user, so the first rule matches none.
	nft(`table inet cut {
		chain out {
			type filter hook output priority 0
			meta skuid >= 0 accept
			tcp dport { 3300, 6789, 6800-7568 } drop
		}
	}
`)
	on := true
	heal = func() {
		if on {
			nft("delete table inet cut")
			on = false
		}
	}
	t.Cleanup(heal)
	return heal
}

// watchersOf counts the watchers of volume vol's image, but for the caller's own.
func watchersOf(t testing.TB, vol string) int {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(vol)
	img, err := rbd.OpenImageReadOnly(ioctx, cephtest.Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	ws, err := img.ListWatchers()
	if err != nil {
		t.Fatal(err)
	}
	return len(ws)
}

// TestKrbdFenceOfAClientThatNobodySees: a mapped client loses its network, until it
// has no monitor session, no watch and no lock left. A Fence of its volume cuts it
// off all the same: once it is back it writes nothing over the next holder's data,
// nor does a new mapping with its old credential. Another disk of the same host
// goes on, and the host takes the volume again with a new credential.
func TestKrbdFenceOfAClientThatNobodySees(t *testing.T) {
	requireKrbd(t)
	monCmd(t, map[string]any{"prefix": "config set", "who": "mon", "name": "mon_session_timeout", "value": "20"})
	t.Cleanup(func() {
		monCmd(t, map[string]any{"prefix": "config rm", "who": "mon", "name": "mon_session_timeout"})
	})
	c, ctx := cephtest.Shared(t), t.Context()
	rt, err := rbdruntime.New(rbdruntime.Config{ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(), Log: slog.New(slog.DiscardHandler),
		AttachmentKeyType: os.Getenv("ECTOBASE_ATTACHMENT_KEY_TYPE")}) // Set for a kernel without aes256k (nix/vmtest/krbd-6-12.py).
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
	n, _ := newPlugin(t)
	grant := func(vol string, epoch int64) *volumepluginv1alpha1.StageRequest {
		t.Helper()
		att := newID("att")
		pub, err := eritest.PublishBound(ctx, vr, &volumeruntimev1alpha1.PublishRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch, Mode: active}, "host-A", eritest.HostAddr(t, c.MonHost))
		if err != nil {
			t.Fatal(err)
		}
		return &volumepluginv1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Host: eritest.Incarnation("h"), Connection: pub.GetConnection()}
	}
	write := func(req *volumepluginv1alpha1.StageRequest) (write func(byte) error, done func()) {
		t.Helper()
		resp, err := n.Stage(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		unstageLater(t, n, req)
		d := openDev(t, device(t, resp), false)
		return func(seed byte) error { _, err := d.WriteAt(pattern(seed), 0); return err }, func() { _ = d.Close() }
	}
	volume := func() string {
		t.Helper()
		vol := newID("vol")
		if _, err := vr.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: vol, SizeBytes: 16 << 20}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = vr.Fence(context.Background(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: 9, Reason: "test"})
			_, _ = vr.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
		})
		return vol
	}
	fenced, other := volume(), volume()
	old := grant(fenced, 1)
	writeOld, done := write(old)
	writeOther, _ := write(grant(other, 1))
	for _, w := range []func(byte) error{writeOld, writeOther} {
		if err := w(1); err != nil {
			t.Fatal(err)
		}
	}
	m := oneMapping(t, n, old.GetAttachmentId())
	address, _, _ := strings.Cut(m.ClientAddr, "/")

	heal := cutKernel(t)
	eventually(t, "nobody sees the client", func() bool { return len(sessionsOf(t, m.User)) == 0 && watchersOf(t, fenced) == 0 })
	forgetLock(t, fenced)
	if _, err := vr.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: fenced, UpToEpoch: 1, Reason: "HostLost"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := listed(t)[address+"/0"]; !ok {
		t.Fatalf("no entry for %s after the Fence: %v", address, listed(t))
	}
	c.WriteImage(t, fenced, pattern(2)) // The next holder.
	heal()

	if err := writeOld(3); err == nil {
		t.Error("the client that nobody saw writes after the Fence")
	}
	if !bytes.Equal(readImage(t, fenced, 0), pattern(2)) {
		t.Error("the next holder's data is gone")
	}
	if err := writeOther(4); err != nil {
		t.Errorf("another disk of the host: %v", err)
	}
	// Its guest started again there: with the old credential nothing maps, also with a
	// plugin that does not know it. With a new one it runs.
	done()
	letGo := &volumepluginv1alpha1.UnstageRequest{AttachmentId: old.GetAttachmentId(), VolumeId: fenced, Epoch: 1}
	if _, err := n.Unstage(ctx, letGo); err != nil {
		t.Fatal(err)
	}
	second, _ := newPlugin(t)
	_, err = second.Stage(ctx, old)
	if err == nil {
		t.Error("the fenced credential maps the volume again")
	}
	t.Logf("Stage with the fenced credential: %v", err)
	if _, err := second.Unstage(ctx, letGo); err != nil {
		t.Error(err)
	}
	writeNew, _ := write(grant(fenced, 2))
	if err := writeNew(5); err != nil {
		t.Errorf("the host with a new credential: %v", err)
	}
}

// forgetLock takes the image's exclusive lock from its owner without excluding it.
func forgetLock(t testing.TB, vol string) {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(vol)
	header := "rbd_header." + c.ImageID(t, vol)
	info, err := ioctx.ListLockers(header, "rbd_lock")
	if err != nil {
		t.Fatal(err)
	}
	for i := range info.Clients {
		if _, err := ioctx.BreakLock(header, "rbd_lock", info.Clients[i], info.Cookies[i]); err != nil {
			t.Fatal(err)
		}
	}
}
