// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"

	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
	"github.com/ectobase/ectobase/pkg/ocidisk/ocidisktest"
)

// matrixDisk is a 5 MiB + 512 B disk with a zero MiB in the middle, so the
// raw writer's zero skipping and the chunk boundaries are exercised.
func matrixDisk() []byte {
	raw := ocidisktest.Pattern(5<<20+512, 61)
	clear(raw[1<<20 : 2<<20])
	return raw
}

// TestImportMatrix imports raw and qcow2, each plain, gzip and zstd, and
// compares checksums of the image read back (spec §6).
func TestImportMatrix(t *testing.T) {
	raw := matrixDisk()
	fixtures, err := registry.PushAll(t.Context(), "disks/matrix", raw)
	if err != nil {
		t.Fatal(err)
	}
	rt := newRuntime(t)
	for _, f := range fixtures {
		t.Run(f.Name, func(t *testing.T) {
			id := newVolumeID(t)
			deleteLater(t, rt, id)
			req := createReq(id, 16<<20, ociSourceOf(f.Reference))
			if info := settle(t, rt, req); info.GetState() != ready {
				t.Fatalf("the import of %s ended %v: %q", f.Name, info.GetState(), info.GetMessage())
			}
			got := readImage(t, id, 16<<20)
			if sha256.Sum256(got[:len(raw)]) != sha256.Sum256(raw) {
				t.Fatalf("the image's checksum differs from the %s disk's", f.Name)
			}
			if !isZero(got[len(raw):]) {
				t.Fatal("the image past the disk is not zero")
			}
		})
	}
}

// TestImportUnpullable: a source that cannot be pulled FAILS the volume
// without a reason (it is no SOURCE_INVALID: nothing was read), with a
// message that names the reference and never the registry password.
func TestImportUnpullable(t *testing.T) {
	wrongType, err := registry.Push(t.Context(), ocidisktest.Artifact{
		Repository: "disks/unpullable", Tag: "wrong-type", ArtifactType: "application/vnd.example.other",
		LayerMediaType: ocidisktest.ArtifactType + ".raw", Layer: ocidisktest.Pattern(4096, 63), VirtualSize: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	const password = "hunter2-never-echoed"
	rt := newRuntime(t)
	for name, ref := range map[string]string{
		"a missing tag":           registry.Host + "/disks/unpullable:missing",
		"another artifact type":   wrongType.Reference,
		"an unreachable registry": "127.0.0.1:1/disks/nowhere:1",
	} {
		t.Run(name, func(t *testing.T) {
			id := newVolumeID(t)
			deleteLater(t, rt, id)
			src := ociSourceOf(ref)
			src.GetOci().RegistryAuth = &volumeruntimev1alpha1.RegistryAuth{Username: "u", Password: password}
			req := createReq(id, 16<<20, src)
			if _, err := rt.CreateVolume(t.Context(), req); err != nil {
				t.Fatalf("CreateVolume of an unpullable source failed as a call: %v", err)
			}
			info := settle(t, rt, req)
			if info.GetState() != failed || info.GetReason() != "" {
				t.Fatalf("an unpullable source ended %v %q, want FAILED without a reason", info.GetState(), info.GetReason())
			}
			if !strings.Contains(info.GetMessage(), ref) {
				t.Fatalf("the message %q does not name the reference", info.GetMessage())
			}
			if strings.Contains(info.GetMessage(), password) {
				t.Fatal("the message echoes the registry password")
			}
		})
	}
}

// TestCephxIsolation: attachment A's key opens A's volume and not B's
// (spec §6).
func TestCephxIsolation(t *testing.T) {
	rt := newRuntime(t)
	volA, volB := newReadyVolume(t, rt), newReadyVolume(t, rt)
	attA, attB := newAttachmentID(), newAttachmentID()
	keys := map[string]string{}
	for att, vol := range map[string]string{attA: volA, attB: volB} {
		resp, err := publish(t, rt, publishReq(att, vol, 1, active))
		if err != nil {
			t.Fatal(err)
		}
		c, err := rbdconn.Parse(resp.GetConnection())
		if err != nil {
			t.Fatal(err)
		}
		keys[att] = string(c.Credential())
	}
	for _, c := range []struct{ att, own, other string }{{attA, volA, volB}, {attB, volB, volA}} {
		img, err := openAs(t, keys[c.att], c.own)
		if err != nil {
			t.Fatalf("%s can't open its own volume: %v", c.att, err)
		}
		_ = img.Close()
		img, err = openAs(t, keys[c.att], c.other)
		if err == nil {
			_ = img.Close()
			t.Fatalf("%s opened another attachment's volume %s", c.att, c.other)
		}
		if errors.Is(err, rbd.ErrNotFound) {
			t.Fatalf("%s sees the other volume as missing, not forbidden: %v", c.att, err)
		}
	}
}

// TestTrackerSurvivesARestart: the epoch rules hold across a new Runtime,
// because the tracker lives in the volume's record (spec §3 State).
func TestTrackerSurvivesARestart(t *testing.T) {
	cfg := testConfig(t)
	first, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	ctx := context.Background()
	id := newVolumeID(t)
	if _, err := first.CreateVolume(ctx, createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	a, b := newAttachmentID(), newAttachmentID()
	// a has a host: one of the last two writers stays on record (compact).
	if _, err := publishBound(first, publishReq(a, id, 1, active)); err != nil {
		t.Fatal(err)
	}
	bReq := publishReq(b, id, 2, active)
	bResp, err := first.Publish(ctx, bReq)
	if err != nil {
		t.Fatal(err)
	}
	if err := unpublish(first, a, id); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	first.Close()

	// The cleanups go through the new runtime: the first is closed.
	second := newRuntimeWith(t, cfg)
	deleteLater(t, second, id)
	t.Cleanup(func() { _ = unpublish(second, b, id) })
	_, err = second.Publish(ctx, publishReq(newAttachmentID(), id, 1, active))
	expectReason(t, err, eristatus.ReasonFenced, "a Publish at the fenced epoch after a restart")
	_, err = second.Publish(ctx, publishReq(a, id, 3, active))
	expectReason(t, err, eristatus.ReasonConflict, "re-Publish of the released attachment after a restart")
	_, err = second.Publish(ctx, publishReq(newAttachmentID(), id, 2, active))
	expectReason(t, err, eristatus.ReasonConflict, "a second holder at the active epoch after a restart")
	again, err := second.Publish(ctx, bReq)
	if err != nil || again.GetConnection().GetHandle() != bResp.GetConnection().GetHandle() {
		t.Fatalf("the live holder's repeated Publish after a restart = %v, %v", again, err)
	}
}
