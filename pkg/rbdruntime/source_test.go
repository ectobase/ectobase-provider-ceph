// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"compress/gzip"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"oras.land/oras-go/v2/content"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase/pkg/ocidisk/ocidisktest"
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
	disk, evil := ocidisktest.Pattern(1<<20, 61), ocidisktest.Pattern(1<<20, 62)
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
		expectFailed(t, importOutcome(t, rt, id, 16<<20, ref), "", "the download was cut off")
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
	disk := ocidisktest.Pattern(1<<20, 63)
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
		ref := pushLayer(t, "large-annotated", "raw", "", ocidisktest.Pattern(4096, 64), 32<<20)
		holdBlobs(t) // the check needs no download
		info := importOutcome(t, rt, newVolumeID(t), 16<<20, ref)
		expectFailed(t, info, eristatus.ReasonSourceTooLarge, "larger than the volume's 16777216")
	})
	t.Run("by its qcow2 header", func(t *testing.T) {
		qcow2, err := ocidisktest.QCOW2Sparse(t.Context(), 32<<20)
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
	f, err := registry.PushDisk(t.Context(), "disks/identity", ocidisktest.Pattern(4096, 65), "raw", "")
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
	ref := pushLayer(t, "fails", "raw", "", ocidisktest.Pattern(4096, 66), 8192)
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
	disk := ocidisktest.Pattern(2<<20, 69)
	for _, reset := range []bool{true, false} {
		name := map[bool]string{true: "reset", false: "cut short"}[reset]
		t.Run(name, func(t *testing.T) {
			for _, compression := range []string{"", "gzip"} {
				f, err := registry.PushDisk(t.Context(), "disks/lost", disk, "raw", compression)
				if err != nil {
					t.Fatal(err)
				}
				registry.Intercept(ocidisktest.CutBlobsAfter(256<<10, 1, reset))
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

// TestImportStaysWithinTheAllowedRegistries: with AllowedRegistries, a
// source elsewhere FAILS without a request to it, and a redirect (or any
// other request) to a host not listed is refused: the tenant names the
// reference, and must not make the provider reach anything else.
func TestImportStaysWithinTheAllowedRegistries(t *testing.T) {
	disk := ocidisktest.Pattern(1<<20, 71)
	f, err := registry.PushDisk(t.Context(), "disks/egress", disk, "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := strings.Cut(registry.Host, ":")
	alias := "localhost:" + port // the same registry under another host
	var reached atomic.Int32
	registry.Intercept(func(w http.ResponseWriter, req *http.Request, next http.Handler) {
		if req.Host == alias {
			reached.Add(1)
		}
		if strings.Contains(req.URL.Path, "/blobs/") && req.Host != alias {
			http.Redirect(w, req, "http://"+alias+req.URL.Path, http.StatusTemporaryRedirect)
			return
		}
		next.ServeHTTP(w, req)
	})
	t.Cleanup(func() { registry.Intercept(nil) })
	run := func(t *testing.T, allowed []string, reference string) *volumeruntimev1alpha1.VolumeInfo {
		cfg := retryConfig(t, 2)
		cfg.AllowedRegistries = allowed
		cfg.PlainHTTPRegistries = append(cfg.PlainHTTPRegistries, alias)
		return importOutcome(t, newRuntimeWith(t, cfg), newVolumeID(t), 16<<20, reference)
	}

	t.Run("a redirect to another host is refused", func(t *testing.T) {
		reached.Store(0)
		expectFailed(t, run(t, []string{registry.Host}, f.Reference), "", "not allowed")
		if n := reached.Load(); n != 0 {
			t.Fatalf("the import followed the redirect to %s (%d requests)", alias, n)
		}
	})
	t.Run("a redirect to a listed host is followed", func(t *testing.T) {
		if info := run(t, []string{registry.Host, "localhost"}, f.Reference); info.GetState() != ready {
			t.Fatalf("the import ended %v %q", info.GetState(), info.GetMessage())
		}
	})
	t.Run("a source in another registry fails", func(t *testing.T) {
		reached.Store(0)
		other := alias + "/disks/egress:raw"
		info := run(t, []string{registry.Host}, other)
		expectFailed(t, info, "", "not allowed")
		if n := reached.Load(); n != 0 {
			t.Fatalf("the import reached the registry not allowed (%d requests)", n)
		}
	})
}

// TestImportMessagesShowNoRemoteDetail: a tenant names any URL as a
// source, e.g. an internal service's. The volume's message says what went
// wrong, never what the service answered: no status text, body, type or
// size. The provider's log has the details.
func TestImportMessagesShowNoRemoteDetail(t *testing.T) {
	const secret = "internal-service-secret-detail"
	registry.Intercept(func(w http.ResponseWriter, req *http.Request, next http.Handler) {
		if strings.Contains(req.URL.Path, "/manifests/") {
			w.Header().Set("Content-Type", "text/html")
			if strings.HasSuffix(req.URL.Path, "/forbidden") {
				http.Error(w, `{"errors":[{"code":"DENIED","message":"`+secret+`"}]}`, http.StatusForbidden)
				return
			}
			_, _ = w.Write([]byte("<html>" + secret + "</html>"))
			return
		}
		next.ServeHTTP(w, req)
	})
	t.Cleanup(func() { registry.Intercept(nil) })
	rt := newRuntimeWith(t, retryConfig(t, 1))
	for _, tag := range []string{"forbidden", "html"} {
		info := importOutcome(t, rt, newVolumeID(t), 16<<20, registry.Host+"/internal/service:"+tag)
		if info.GetState() != failed {
			t.Fatalf("%s: the import ended %v", tag, info.GetState())
		}
		// The message names the source, whose port may contain "403".
		m := strings.ReplaceAll(info.GetMessage(), registry.Host, "<registry>")
		if strings.Contains(m, secret) || strings.Contains(m, "text/html") || strings.Contains(m, "403") || strings.Contains(m, "status") {
			t.Fatalf("%s: the message %q shows what the service answered", tag, info.GetMessage())
		}
	}
}
