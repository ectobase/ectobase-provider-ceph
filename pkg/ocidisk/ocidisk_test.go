// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocidisk_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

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
	if _, err := ocidisk.Resolve(t.Context(), two.Reference, "", opts()); err == nil {
		t.Fatal("Resolve accepted an index with two disk manifests")
	}
}

func TestResolveRejects(t *testing.T) {
	layer := ocitest.Pattern(4096, 4)
	cases := []struct {
		name string
		a    ocitest.Artifact
	}{
		{"another artifact type", ocitest.Artifact{ArtifactType: "application/vnd.example.other", LayerMediaType: ocitest.ArtifactType + ".raw", VirtualSize: 4096}},
		{"two layers", ocitest.Artifact{LayerMediaType: ocitest.ArtifactType + ".raw", VirtualSize: 4096, ExtraLayer: true}},
		{"an unknown layer media type", ocitest.Artifact{LayerMediaType: ocitest.ArtifactType + ".vmdk", VirtualSize: 4096}},
		{"no virtual size", ocitest.Artifact{LayerMediaType: ocitest.ArtifactType + ".raw"}},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.a.Repository, c.a.Tag, c.a.Layer = "disks/rejects", fmt.Sprintf("case%d", i), layer
			p, err := registry.Push(t.Context(), c.a)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ocidisk.Resolve(t.Context(), p.Reference, "", opts()); err == nil {
				t.Fatal("Resolve accepted it")
			}
		})
	}
	t.Run("an unknown tag", func(t *testing.T) {
		if _, err := ocidisk.Resolve(t.Context(), registry.Host+"/disks/rejects:missing", "", opts()); err == nil {
			t.Fatal("Resolve of a missing tag succeeded")
		}
	})
	t.Run("a reference without tag or digest", func(t *testing.T) {
		if _, err := ocidisk.Resolve(t.Context(), registry.Host+"/disks/rejects", "", opts()); err == nil {
			t.Fatal("Resolve of a bare name succeeded")
		}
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
	if err == nil {
		t.Fatal("a layer that is not gzip read without an error")
	}
}
