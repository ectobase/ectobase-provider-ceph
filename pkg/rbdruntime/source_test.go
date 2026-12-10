// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"compress/gzip"
	"log/slog"
	"testing"

	"oras.land/oras-go/v2/content"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
)

// serveWrong makes the registry answer layer's downloads with body, under
// layer's length, until the test ends.
func serveWrong(t testing.TB, layer, body []byte) {
	dgst := content.NewDescriptorFromBytes("", layer).Digest.String()
	registry.ServeBlob(dgst, body, len(layer))
	t.Cleanup(func() { registry.ServeBlob(dgst, nil, 0) })
}

// TestImportRefusesWrongBytes: a registry serving other bytes than the
// manifest's layer digest FAILS the volume, however the bytes end.
func TestImportRefusesWrongBytes(t *testing.T) {
	disk, evil := ocitest.Pattern(1<<20, 61), ocitest.Pattern(1<<20, 62)
	rt := newRuntime(t)

	t.Run("raw, the same length", func(t *testing.T) {
		ref := pushLayer(t, "wrong-raw", "raw", "", disk, 1<<20)
		serveWrong(t, disk, evil)
		expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, ref), eristatus.ReasonSourceInvalid, "does not match its descriptor")
	})
	t.Run("gzip, cut before its trailer", func(t *testing.T) {
		// The wrong stream decompresses to the annotated size, then ends
		// early (the response is shorter than its Content-Length): the
		// unexpected EOF must not pass for the end of the disk, which
		// would skip the digest check and make the wrong disk READY. A
		// response cut short is the network's doing, retried until the
		// attempts run out: the volume FAILS without a reason.
		layer := gzipOf(t, disk)
		wrong := gzipOf(t, evil)
		ref := pushLayer(t, "wrong-gzip", "raw", "gzip", layer, 1<<20)
		serveWrong(t, layer, wrong[:len(wrong)-8])
		id := newVolumeID(t)
		expectFailed(t, importOutcome(t, rt, id, 16<<20, ref), "", "the download failed")
		if rec := readRecordOf(t, rt, id); rec.FailedAttempts != rt.cfg.MaxImportAttempts {
			t.Fatalf("%d failed attempts, want %d", rec.FailedAttempts, rt.cfg.MaxImportAttempts)
		}
	})
}

func gzipOf(t testing.TB, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestImportChecksTheRawLength: a raw disk shorter or longer than its
// annotation FAILS.
func TestImportChecksTheRawLength(t *testing.T) {
	disk := ocitest.Pattern(1<<20, 63)
	rt := newRuntime(t)
	short := pushLayer(t, "raw-short", "raw", "", disk, 2<<20)
	expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, short), eristatus.ReasonSourceInvalid, "its annotation says 2097152")
	long := pushLayer(t, "raw-long", "raw", "", disk, 1<<19)
	expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, long), eristatus.ReasonSourceInvalid, "longer than its annotated 524288")
}

// TestImportTooLarge: a disk larger than the volume is SOURCE_TOO_LARGE,
// whether its annotation says so (found before the download) or only
// qemu-img does.
func TestImportTooLarge(t *testing.T) {
	rt := newRuntime(t)
	t.Run("by its annotation, before the download", func(t *testing.T) {
		ref := pushLayer(t, "large-annotated", "raw", "", ocitest.Pattern(4096, 64), 32<<20)
		holdBlobs(t) // the check needs no download
		info := importOutcome(t, rt, newVolumeID(t), 16<<20, ref)
		expectFailed(t, info, eristatus.ReasonSourceTooLarge, "larger than the volume's 16777216")
	})
	t.Run("by its qcow2 header", func(t *testing.T) {
		qcow2, err := ocitest.QCOW2Sparse(t.Context(), 32<<20)
		if err != nil {
			t.Fatal(err)
		}
		ref := pushLayer(t, "large-qcow2", "qcow2", "", qcow2, 1<<20)
		info := importOutcome(t, rt, newVolumeID(t), 16<<20, ref)
		expectFailed(t, info, eristatus.ReasonSourceTooLarge, "the qcow2 disk is 33554432 bytes")
		expectNoScratch(t, rt)
	})
}

// TestSourceIdentityIncludesTheDigest: the same reference with another
// digest, or without one, is another source: CONFLICT.
func TestSourceIdentityIncludesTheDigest(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/identity", ocitest.Pattern(4096, 65), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	rt := newRuntime(t)
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	pinned := func(digest string) *volumeruntimev1alpha1.VolumeSource {
		s := ociSourceOf(f.Reference)
		s.GetOci().Digest = digest
		return s
	}
	if info := settle(t, rt, createReq(id, 16<<20, pinned(f.Digest))); info.GetState() != ready {
		t.Fatalf("the import ended %v %q", info.GetState(), info.GetMessage())
	}
	other := "sha256:" + string(bytes.Repeat([]byte("0"), 64))
	_, err = rt.CreateVolume(t.Context(), createReq(id, 16<<20, pinned(other)))
	expectReason(t, err, eristatus.ReasonConflict, "CreateVolume with the same reference and another digest")
	_, err = rt.CreateVolume(t.Context(), createReq(id, 16<<20, ociSourceOf(f.Reference)))
	expectReason(t, err, eristatus.ReasonConflict, "CreateVolume with the same reference and no digest")
}

// TestFailedVolumeIsNotReimported: a FAILED volume stays FAILED on every
// repeated CreateVolume, and starts no import.
func TestFailedVolumeIsNotReimported(t *testing.T) {
	rt := newRuntime(t)
	ref := pushLayer(t, "fails", "raw", "", ocitest.Pattern(4096, 66), 8192)
	id := newVolumeID(t)
	req := createReq(id, 16<<20, ociSourceOf(ref))
	expectFailed(t, importOutcome(t, rt, id, 16<<20, ref), eristatus.ReasonSourceInvalid, "annotation")
	before := readRecordOf(t, rt, id)
	resp, err := rt.CreateVolume(t.Context(), req)
	if err != nil || resp.GetVolume().GetState() != failed {
		t.Fatalf("CreateVolume of a FAILED volume = %v, %v", resp, err)
	}
	if rt.imports.active(id) {
		t.Fatal("CreateVolume of a FAILED volume started an import")
	}
	if _, ok, err := rt.claimImport(t.Context(), id, ref); err != nil || ok {
		t.Fatalf("claimImport of a FAILED volume = %v, %v; want no claim", ok, err)
	}
	if after := readRecordOf(t, rt, id); after.ImportAttempts != before.ImportAttempts || after.Phase != phaseFailed {
		t.Fatalf("the FAILED volume's record changed: %+v, was %+v", after, before)
	}
}

// TestFinishImportIgnoresAStaleAttempt: an attempt superseded by a later
// one records nothing.
func TestFinishImportIgnoresAStaleAttempt(t *testing.T) {
	rt := newRuntime(t)
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	if err := rt.cluster.ensureNamespace(id); err != nil {
		t.Fatal(err)
	}
	if err := rt.store.withLock(t.Context(), id, func(l *locked) error {
		return l.save(&record{Requested: 1 << 20, Size: 1 << 20, Phase: phaseProvisioning, ImportAttempts: 2})
	}); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	rt.finishImport(id, "ref", 1, nil, log)
	if rec := readRecordOf(t, rt, id); rec.Phase != phaseProvisioning {
		t.Fatalf("a stale attempt's outcome was recorded: %s", rec.Phase)
	}
	rt.finishImport(id, "ref", 2, nil, log)
	if rec := readRecordOf(t, rt, id); rec.Phase != phaseReady {
		t.Fatalf("the latest attempt's outcome was not recorded: %s", rec.Phase)
	}
}

// TestImportRetriesALostDownload: a download the network cuts off
// part-way, by a reset or by a response shorter than its Content-Length,
// is no fault of the source's: the attempt fails transiently, and the next
// one imports the disk.
func TestImportRetriesALostDownload(t *testing.T) {
	disk := ocitest.Pattern(2<<20, 69)
	for _, reset := range []bool{true, false} {
		name := map[bool]string{true: "reset", false: "cut short"}[reset]
		t.Run(name, func(t *testing.T) {
			for _, compression := range []string{"", "gzip"} {
				f, err := registry.PushDisk(t.Context(), "disks/lost", disk, "raw", compression)
				if err != nil {
					t.Fatal(err)
				}
				registry.Intercept(ocitest.CutBlobsAfter(256<<10, 1, reset))
				rt := newRuntimeWith(t, retryConfig(t, 3))
				id := newVolumeID(t)
				info := importOutcome(t, rt, id, 16<<20, f.Reference)
				registry.Intercept(nil)
				if info.GetState() != ready {
					t.Fatalf("%s: the import ended %v, reason %q: %q; want READY after a retry", f.Name, info.GetState(), info.GetReason(), info.GetMessage())
				}
				if rec := readRecordOf(t, rt, id); rec.FailedAttempts != 1 {
					t.Fatalf("%s: %d failed attempts, want 1", f.Name, rec.FailedAttempts)
				}
				if got := readImage(t, id, len(disk)); !bytes.Equal(got, disk) {
					t.Fatalf("%s: the retried import wrote other bytes", f.Name)
				}
			}
		})
	}
	t.Run("a layer that is not gzip is invalid", func(t *testing.T) {
		ref := pushLayer(t, "not-gzip", "raw", "gzip", disk, int64(len(disk)))
		rt := newRuntimeWith(t, retryConfig(t, 3))
		expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, ref), eristatus.ReasonSourceInvalid, "gzip")
	})
}
