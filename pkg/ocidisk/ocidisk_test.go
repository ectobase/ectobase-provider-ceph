// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocidisk_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"oras.land/oras-go/v2/content"

	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/ocidisk"
)

var registry *ocitest.Registry

func TestMain(m *testing.M) {
	r, err := ocitest.Start(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	registry = r
	code := m.Run()
	r.Close()
	os.Exit(code)
}

func opts() ocidisk.Options { return ocidisk.Options{PlainHTTP: []string{registry.Host}} }

func TestParseMediaType(t *testing.T) {
	good := map[string][2]string{
		"application/vnd.ectobase.disk.v1.raw":        {"raw", ""},
		"application/vnd.ectobase.disk.v1.raw+gzip":   {"raw", "gzip"},
		"application/vnd.ectobase.disk.v1.raw+zstd":   {"raw", "zstd"},
		"application/vnd.ectobase.disk.v1.qcow2":      {"qcow2", ""},
		"application/vnd.ectobase.disk.v1.qcow2+gzip": {"qcow2", "gzip"},
		"application/vnd.ectobase.disk.v1.qcow2+zstd": {"qcow2", "zstd"},
	}
	for mt, want := range good {
		f, c, err := ocidisk.ParseMediaType(mt)
		if err != nil || string(f) != want[0] || string(c) != want[1] {
			t.Errorf("ParseMediaType(%q) = %q, %q, %v; want %q, %q", mt, f, c, err, want[0], want[1])
		}
	}
	for _, mt := range []string{
		"", "application/vnd.ectobase.disk.v1", "application/vnd.ectobase.disk.v1.vmdk",
		"application/vnd.ectobase.disk.v1.raw+", "application/vnd.ectobase.disk.v1.raw+xz",
		"application/vnd.oci.image.layer.v1.tar+gzip",
	} {
		if _, _, err := ocidisk.ParseMediaType(mt); err == nil {
			t.Errorf("ParseMediaType(%q) accepted it", mt)
		}
	}
}

// TestResolveAndOpen reads every variant back: raw yields the raw bytes,
// qcow2 the qcow2 file, both decompressed and verified.
func TestResolveAndOpen(t *testing.T) {
	raw := ocitest.Pattern(2<<20+4096, 11)
	fixtures, err := registry.PushAll(t.Context(), "disks/resolve", raw)
	if err != nil {
		t.Fatal(err)
	}
	qcow2, err := ocitest.QCOW2(t.Context(), raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fixtures {
		t.Run(f.Name, func(t *testing.T) {
			for _, digest := range []string{"", f.Digest} {
				art, err := ocidisk.Resolve(t.Context(), f.Reference, digest, opts())
				if err != nil {
					t.Fatalf("Resolve(%s, digest %q): %v", f.Reference, digest, err)
				}
				if art.VirtualSize != int64(len(raw)) {
					t.Fatalf("VirtualSize = %d, want %d", art.VirtualSize, len(raw))
				}
				if art.Manifest.Digest.String() != f.Digest {
					t.Fatalf("resolved manifest %s, want %s", art.Manifest.Digest, f.Digest)
				}
				want := raw
				if strings.HasPrefix(f.Name, "qcow2") {
					want = qcow2
					if art.Format != ocidisk.FormatQCOW2 {
						t.Fatalf("Format = %q, want qcow2", art.Format)
					}
				} else if art.Format != ocidisk.FormatRaw {
					t.Fatalf("Format = %q, want raw", art.Format)
				}
				rc, err := art.Open(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(rc)
				_ = rc.Close()
				if err != nil {
					t.Fatalf("reading the disk: %v", err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("read %d bytes, other than the %d pushed", len(got), len(want))
				}
			}
		})
	}
}

func TestResolveIndex(t *testing.T) {
	disk, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/indexed", Tag: "disk",
		LayerMediaType: ocitest.ArtifactType + ".raw", Layer: ocitest.Pattern(4096, 3), VirtualSize: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	other, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/indexed", Tag: "other", ArtifactType: "application/vnd.example.other",
		LayerMediaType: "application/octet-stream", Layer: []byte("x"),
	})
	if err != nil {
		t.Fatal(err)
	}
	one, err := registry.PushIndex(t.Context(), "disks/indexed", "one", disk, other)
	if err != nil {
		t.Fatal(err)
	}
	art, err := ocidisk.Resolve(t.Context(), one.Reference, "", opts())
	if err != nil {
		t.Fatalf("Resolve of an index with one disk manifest: %v", err)
	}
	if art.Manifest.Digest != disk.Descriptor.Digest {
		t.Fatalf("picked manifest %s, want %s", art.Manifest.Digest, disk.Descriptor.Digest)
	}
	if art.Resolved.Digest != one.Descriptor.Digest {
		t.Fatalf("resolved %s, want the index %s", art.Resolved.Digest, one.Descriptor.Digest)
	}
	// An index entry without an artifactType: the manifest's own decides
	// (core docs/oci-disk-artifact.md).
	bare, bareOther := disk, other
	bare.Descriptor.ArtifactType, bareOther.Descriptor.ArtifactType = "", ""
	untyped, err := registry.PushIndex(t.Context(), "disks/indexed", "untyped", bareOther, bare)
	if err != nil {
		t.Fatal(err)
	}
	art, err = ocidisk.Resolve(t.Context(), untyped.Reference, "", opts())
	if err != nil {
		t.Fatalf("Resolve of an index whose entries carry no artifactType: %v", err)
	}
	if art.Manifest.Digest != disk.Descriptor.Digest {
		t.Fatalf("picked manifest %s from the untyped index, want %s", art.Manifest.Digest, disk.Descriptor.Digest)
	}
	two, err := registry.PushIndex(t.Context(), "disks/indexed", "two", disk, disk)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ocidisk.Resolve(t.Context(), two.Reference, "", opts()); !errors.Is(err, ocidisk.ErrInvalid) {
		t.Fatalf("Resolve of an index with two disk manifests = %v, want ErrInvalid", err)
	}
	none, err := registry.PushIndex(t.Context(), "disks/indexed", "none", other)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ocidisk.Resolve(t.Context(), none.Reference, "", opts()); err == nil || errors.Is(err, ocidisk.ErrInvalid) {
		t.Fatalf("Resolve of an index without a disk manifest = %v, want an error other than ErrInvalid", err)
	}
}

func TestResolveRejects(t *testing.T) {
	layer := ocitest.Pattern(4096, 4)
	// invalid: a malformed ectobase disk artifact is ErrInvalid; an
	// artifact of another type is not one, so it is not.
	cases := []struct {
		name    string
		a       ocitest.Artifact
		invalid bool
	}{
		{"another artifact type", ocitest.Artifact{ArtifactType: "application/vnd.example.other", LayerMediaType: ocitest.ArtifactType + ".raw", VirtualSize: 4096}, false},
		{"two layers", ocitest.Artifact{LayerMediaType: ocitest.ArtifactType + ".raw", VirtualSize: 4096, ExtraLayer: true}, true},
		{"an unknown layer media type", ocitest.Artifact{LayerMediaType: ocitest.ArtifactType + ".vmdk", VirtualSize: 4096}, true},
		{"no virtual size", ocitest.Artifact{LayerMediaType: ocitest.ArtifactType + ".raw"}, true},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.a.Repository, c.a.Tag, c.a.Layer = "disks/rejects", fmt.Sprintf("case%d", i), layer
			p, err := registry.Push(t.Context(), c.a)
			if err != nil {
				t.Fatal(err)
			}
			_, err = ocidisk.Resolve(t.Context(), p.Reference, "", opts())
			if err == nil {
				t.Fatal("Resolve accepted it")
			}
			if errors.Is(err, ocidisk.ErrInvalid) != c.invalid {
				t.Fatalf("Resolve = %v; ErrInvalid %v, want %v", err, !c.invalid, c.invalid)
			}
		})
	}
	notInvalid := func(t *testing.T, err error, what string) {
		t.Helper()
		if err == nil || errors.Is(err, ocidisk.ErrInvalid) {
			t.Fatalf("Resolve of %s = %v, want an error other than ErrInvalid", what, err)
		}
	}
	t.Run("an unknown tag", func(t *testing.T) {
		_, err := ocidisk.Resolve(t.Context(), registry.Host+"/disks/rejects:missing", "", opts())
		notInvalid(t, err, "a missing tag")
	})
	t.Run("a reference without tag or digest", func(t *testing.T) {
		_, err := ocidisk.Resolve(t.Context(), registry.Host+"/disks/rejects", "", opts())
		notInvalid(t, err, "a bare name")
	})
	t.Run("an unreachable registry", func(t *testing.T) {
		_, err := ocidisk.Resolve(t.Context(), "127.0.0.1:1/disks/nowhere:1", "", ocidisk.Options{PlainHTTP: []string{"127.0.0.1:1"}})
		notInvalid(t, err, "an unreachable registry")
	})
}

func TestOpenRejectsACorruptLayer(t *testing.T) {
	p, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/corrupt", Tag: "1",
		LayerMediaType: ocitest.ArtifactType + ".raw+gzip", Layer: []byte("this is not gzip data"), VirtualSize: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	art, err := ocidisk.Resolve(t.Context(), p.Reference, "", opts())
	if err != nil {
		t.Fatal(err)
	}
	rc, err := art.Open(t.Context())
	if err == nil {
		_, err = io.ReadAll(rc)
		_ = rc.Close()
	}
	if !errors.Is(err, ocidisk.ErrInvalid) {
		t.Fatalf("a layer that is not gzip read with error %v, want ErrInvalid", err)
	}
}

func TestResolveRejectsABadVirtualSize(t *testing.T) {
	for i, vs := range []string{"0", "-4096", "4k", ""} {
		t.Run(fmt.Sprintf("%q", vs), func(t *testing.T) {
			p, err := registry.Push(t.Context(), ocitest.Artifact{
				Repository: "disks/rejects", Tag: fmt.Sprintf("size%d", i),
				LayerMediaType: ocitest.ArtifactType + ".raw", Layer: ocitest.Pattern(4096, 5),
				Annotations: map[string]string{ocitest.AnnotationVirtualSize: vs},
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = ocidisk.Resolve(t.Context(), p.Reference, "", opts())
			if !errors.Is(err, ocidisk.ErrInvalid) || !strings.Contains(err.Error(), "not a positive byte count") {
				t.Fatalf("Resolve with virtual size %q = %v, want it refused", vs, err)
			}
		})
	}
}

// TestResolveRejectsAnOversizedManifest: a manifest is read whole into
// memory, so one whose descriptor says it is over 4 MiB is refused before
// it is fetched. (Registries and oras-go refuse to store one, so the index
// entry says so.)
func TestResolveRejectsAnOversizedManifest(t *testing.T) {
	p, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/rejects", Tag: "huge-entry",
		LayerMediaType: ocitest.ArtifactType + ".raw", Layer: ocitest.Pattern(4096, 6), VirtualSize: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	p.Descriptor.Size = 4<<20 + 1
	idx, err := registry.PushIndex(t.Context(), "disks/rejects", "huge", p)
	if err != nil {
		t.Fatal(err)
	}
	_, err = ocidisk.Resolve(t.Context(), idx.Reference, "", opts())
	if !errors.Is(err, ocidisk.ErrNotDisk) || !strings.Contains(err.Error(), "is more than 4194304 bytes") {
		t.Fatalf("Resolve of an index naming a manifest over 4 MiB = %v, want it refused for its size", err)
	}
}

// TestOpenRejectsALargeZstdWindow: a zstd frame declaring a window over the
// decoder's 128 MiB cap is refused, not allocated.
func TestOpenRejectsALargeZstdWindow(t *testing.T) {
	disk := ocitest.Pattern(4096, 7)
	for window, ok := range map[int]bool{128 << 20: true, 256 << 20: false} {
		t.Run(fmt.Sprint(window>>20, "MiB"), func(t *testing.T) {
			layer, err := ocitest.ZstdWindow(disk, window)
			if err != nil {
				t.Fatal(err)
			}
			p, err := registry.Push(t.Context(), ocitest.Artifact{
				Repository: "disks/window", Tag: fmt.Sprint(window >> 20),
				LayerMediaType: ocitest.ArtifactType + ".raw+zstd", Layer: layer, VirtualSize: 4096,
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := readDisk(t, p.Reference)
			if ok && (err != nil || !bytes.Equal(got, disk)) {
				t.Fatalf("a %d-byte window: %v", window, err)
			}
			if !ok && (!errors.Is(err, ocidisk.ErrInvalid) || !strings.Contains(err.Error(), "window")) {
				t.Fatalf("a %d-byte window read with error %v, want it refused", window, err)
			}
		})
	}
}

// readDisk resolves reference and reads its disk to the end.
func readDisk(t *testing.T, reference string) ([]byte, error) {
	t.Helper()
	art, err := ocidisk.Resolve(t.Context(), reference, "", opts())
	if err != nil {
		t.Fatal(err)
	}
	rc, err := art.Open(t.Context())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	return io.ReadAll(rc)
}

// TestOpenStalls: a download that receives nothing for the idle timeout
// fails with ErrStalled.
func TestOpenStalls(t *testing.T) {
	p, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/stall", Tag: "1",
		LayerMediaType: ocitest.ArtifactType + ".raw", Layer: ocitest.Pattern(4096, 8), VirtualSize: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	o := opts()
	o.IdleTimeout = 300 * time.Millisecond
	art, err := ocidisk.Resolve(t.Context(), p.Reference, "", o)
	if err != nil {
		t.Fatal(err)
	}
	registry.HoldBlobs()
	defer registry.ReleaseBlobs()
	start := time.Now()
	rc, err := art.Open(t.Context())
	if err == nil {
		_ = rc.Close()
	}
	if !errors.Is(err, ocidisk.ErrStalled) || errors.Is(err, ocidisk.ErrInvalid) || time.Since(start) > 5*time.Second {
		t.Fatalf("Open from a registry that sends nothing = %v after %v, want ErrStalled after 300ms", err, time.Since(start))
	}
}

// TestOpenReportsACutLayer: a compressed layer whose response ends early
// (short of its Content-Length) with the stream complete except its trailer
// reads to an error that no consumer can take for the end of the disk: not
// io.EOF, not io.ErrUnexpectedEOF (what io.ReadFull returns for a short
// final read). The response was cut short: ErrTransport, which a retry may
// fix, not ErrInvalid.
func TestOpenReportsACutLayer(t *testing.T) {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(ocitest.Pattern(1<<20, 9))
	_ = w.Close()
	layer := buf.Bytes()
	p, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/cut", Tag: "1",
		LayerMediaType: ocitest.ArtifactType + ".raw+gzip", Layer: layer, VirtualSize: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	dgst := content.NewDescriptorFromBytes("", layer).Digest.String()
	registry.ServeBlob(dgst, layer[:len(layer)-8], len(layer))
	defer registry.ServeBlob(dgst, nil, 0)
	_, err = readDisk(t, p.Reference)
	if !errors.Is(err, ocidisk.ErrTransport) || errors.Is(err, ocidisk.ErrInvalid) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		t.Fatalf("reading a layer cut before its gzip trailer = %v, want ErrTransport, not ErrInvalid nor io.(Unexpected)EOF", err)
	}
}

// TestOpenRejectsWrongBytes: a layer whose bytes are not its digest's is
// ErrInvalid.
func TestOpenRejectsWrongBytes(t *testing.T) {
	layer := ocitest.Pattern(1<<20, 10)
	p, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/wrong", Tag: "1",
		LayerMediaType: ocitest.ArtifactType + ".raw", Layer: layer, VirtualSize: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	dgst := content.NewDescriptorFromBytes("", layer).Digest.String()
	registry.ServeBlob(dgst, ocitest.Pattern(1<<20, 11), len(layer))
	defer registry.ServeBlob(dgst, nil, 0)
	if _, err := readDisk(t, p.Reference); !errors.Is(err, ocidisk.ErrInvalid) {
		t.Fatalf("reading a layer of other bytes than its digest = %v, want ErrInvalid", err)
	}
}

// TestOpenIsTooSlow: a registry that sends a few bytes now and then never
// idles; under the throughput floor the download fails with ErrTooSlow,
// a transport error, after the grace and a window.
func TestOpenIsTooSlow(t *testing.T) {
	p, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/drip", Tag: "1",
		LayerMediaType: ocitest.ArtifactType + ".raw", Layer: ocitest.Pattern(1<<20, 9), VirtualSize: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	o := opts()
	o.IdleTimeout = time.Minute
	o.MinThroughput, o.ThroughputWindow, o.ThroughputGrace = 64<<10, 500*time.Millisecond, 500*time.Millisecond
	art, err := ocidisk.Resolve(t.Context(), p.Reference, "", o)
	if err != nil {
		t.Fatal(err)
	}
	registry.Intercept(ocitest.ThrottleBlobs(16, 20*time.Millisecond))
	defer registry.Intercept(nil)
	start := time.Now()
	_, err = func() ([]byte, error) {
		rc, err := art.Open(t.Context())
		if err != nil {
			return nil, err
		}
		defer func() { _ = rc.Close() }()
		return io.ReadAll(rc)
	}()
	if !errors.Is(err, ocidisk.ErrTooSlow) || !errors.Is(err, ocidisk.ErrTransport) || errors.Is(err, ocidisk.ErrInvalid) || time.Since(start) > 5*time.Second {
		t.Fatalf("a download at 800 B/s = %v after %v, want ErrTooSlow after about 1s", err, time.Since(start))
	}
	// At full speed the same floor passes.
	registry.Intercept(nil)
	rc, err := art.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	if b, err := io.ReadAll(rc); err != nil || len(b) != 1<<20 {
		t.Fatalf("a fast download under the floor's watch: %d bytes, %v", len(b), err)
	}
}
