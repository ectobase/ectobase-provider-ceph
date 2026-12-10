// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package endtoend checks the provider's whole path over ERI: a volume is
// imported from a qcow2+zstd OCI disk, published, staged on a host and read
// through vhost-user-blk as cloud-hypervisor would read it.
package endtoend

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
	"github.com/ectobase/ectobase-provider-ceph/internal/vhostblk"
	"github.com/ectobase/ectobase-provider-ceph/pkg/qsdnode"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

var registry *ocitest.Registry

func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	r, err := ocitest.Start(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer r.Close()
	registry = r
	return cephtest.Run(m)
}

func id(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

func TestImportPublishStageRead(t *testing.T) {
	c := cephtest.Shared(t)
	ctx := t.Context()
	raw := ocitest.Pattern(4<<20+512, 71)
	disk, err := registry.PushDisk(ctx, "disks/e2e", raw, "qcow2", "zstd")
	if err != nil {
		t.Fatal(err)
	}

	rt, err := rbdruntime.New(rbdruntime.Config{
		ConfPath: c.ConfPath, KeyringPath: c.KeyringPath, Pool: c.Pool, StateDir: t.TempDir(),
		PlainHTTPRegistries: []string{registry.Host}, Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	vr := volumeruntimev1alpha1.NewVolumeRuntimeClient(eritest.Serve(t, rt.Register))
	stateDir, err := os.MkdirTemp("/tmp", "e2e-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(stateDir) })
	node, err := qsdnode.New(qsdnode.Options{StateDir: stateDir, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	vn := volumenodev1alpha1.NewVolumeNodeClient(eritest.Serve(t, node.Register))

	vol, att := id("vol"), id("att")
	deleteVolume := func() error {
		_, err := vr.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
		return err
	}
	unpublish := func() error {
		_, err := vr.Unpublish(context.Background(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1})
		return err
	}
	unstage := func() error {
		_, err := vn.Unstage(context.Background(), &volumenodev1alpha1.UnstageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1})
		return err
	}
	t.Cleanup(func() { _ = deleteVolume() })
	t.Cleanup(func() { _ = unpublish() })
	t.Cleanup(func() { _ = unstage() })

	// Import.
	create := &volumeruntimev1alpha1.CreateVolumeRequest{
		VolumeId: vol, SizeBytes: 64 << 20,
		Source: &volumeruntimev1alpha1.VolumeSource{Kind: &volumeruntimev1alpha1.VolumeSource_Oci{
			Oci: &volumeruntimev1alpha1.OCIImage{Reference: disk.Reference, Digest: disk.Digest},
		}},
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		resp, err := vr.CreateVolume(ctx, create)
		if err != nil {
			t.Fatal(err)
		}
		if s := resp.GetVolume().GetState(); s == volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY {
			break
		} else if s != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING || time.Now().After(deadline) {
			t.Fatalf("the import ended %v: %q", s, resp.GetVolume().GetMessage())
		}
		time.Sleep(200 * time.Millisecond)
	}

	// Publish, then stage the published connection.
	pub, err := vr.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE})
	if err != nil {
		t.Fatal(err)
	}
	st, err := vn.Stage(ctx, &volumenodev1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Connection: pub.GetConnection()})
	if err != nil {
		t.Fatal(err)
	}

	// Read the disk as the hypervisor would.
	client, err := vhostblk.Dial(st.GetDevice().GetVhostUserBlkSocket(), 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 0, len(raw))
	for off := 0; off < len(raw); {
		chunk := make([]byte, min(1<<20, len(raw)-off))
		if _, err := client.ReadAt(chunk, int64(off)); err != nil {
			t.Fatalf("reading at %d: %v", off, err)
		}
		got = append(got, chunk...)
		off += len(chunk)
	}
	_ = client.Close()
	if !bytes.Equal(got, raw) {
		t.Fatal("the staged volume serves other bytes than the imported disk")
	}

	// Release in the order core does: Unstage, Unpublish, DeleteVolume.
	if err := unstage(); err != nil {
		t.Fatalf("Unstage: %v", err)
	}
	if err := unpublish(); err != nil {
		t.Fatalf("Unpublish: %v", err)
	}
	if err := deleteVolume(); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
}
