// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocitest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"math/bits"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry/remote"
)

const (
	// ArtifactType is the ectobase disk artifact type.
	ArtifactType = "application/vnd.ectobase.disk.v1"
	// AnnotationVirtualSize is the manifest annotation with the disk's size.
	AnnotationVirtualSize = "dev.ectobase.disk.virtual-size"
	// created fixes org.opencontainers.image.created, so pushes are
	// reproducible.
	created = "2026-01-01T00:00:00Z"
)

// Pattern returns n bytes of a deterministic pseudo-random pattern for seed:
// every 512-byte sector differs, so a misplaced sector changes a checksum.
func Pattern(n int, seed uint64) []byte {
	b := make([]byte, n)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	for i := 0; i < n; i += 8 {
		v := rng.Uint64()
		for j := 0; j < 8 && i+j < n; j++ {
			b[i+j] = byte(v >> (8 * j))
		}
	}
	return b
}

// QCOW2 converts a raw disk image to qcow2 with qemu-img.
func QCOW2(ctx context.Context, raw []byte) ([]byte, error) {
	dir, err := os.MkdirTemp("", "ocitest-qcow2-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	in, out := filepath.Join(dir, "disk.raw"), filepath.Join(dir, "disk.qcow2")
	if err := os.WriteFile(in, raw, 0o600); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, "qemu-img", "convert", "-f", "raw", "-O", "qcow2", in, out)
	if b, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("qemu-img convert: %w: %s", err, b)
	}
	return os.ReadFile(out)
}

// Compress compresses b with "gzip" or "zstd"; "" returns b.
func Compress(b []byte, compression string) ([]byte, error) {
	var buf bytes.Buffer
	switch compression {
	case "":
		return b, nil
	case "gzip":
		w := gzip.NewWriter(&buf)
		if _, err := w.Write(b); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
	case "zstd":
		w, err := zstd.NewWriter(&buf)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(b); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown compression %q", compression)
	}
	return buf.Bytes(), nil
}

// Artifact is an artifact to push. The zero ArtifactType is ArtifactType; a
// zero VirtualSize leaves the annotation out; ExtraLayer adds a second layer.
type Artifact struct {
	Repository     string
	Tag            string
	ArtifactType   string
	LayerMediaType string
	Layer          []byte
	VirtualSize    int64
	ExtraLayer     bool
	// Annotations are more manifest annotations; they override the others.
	Annotations map[string]string
}

// Pushed is a pushed manifest.
type Pushed struct {
	// Reference is host/repository:tag.
	Reference string
	// Descriptor is the manifest's descriptor (digest, size, artifactType).
	Descriptor ocispec.Descriptor
}

func (r *Registry) repository(name string) (*remote.Repository, error) {
	repo, err := remote.NewRepository(r.Host + "/" + name)
	if err != nil {
		return nil, err
	}
	repo.PlainHTTP = true
	return repo, nil
}

// Push pushes a: its layer, an OCI 1.1 manifest with the empty config, and
// the tag.
func (r *Registry) Push(ctx context.Context, a Artifact) (Pushed, error) {
	repo, err := r.repository(a.Repository)
	if err != nil {
		return Pushed{}, err
	}
	artifactType := a.ArtifactType
	if artifactType == "" {
		artifactType = ArtifactType
	}
	layer := content.NewDescriptorFromBytes(a.LayerMediaType, a.Layer)
	layer.Annotations = map[string]string{ocispec.AnnotationTitle: "disk"}
	if err := repo.Push(ctx, layer, bytes.NewReader(a.Layer)); err != nil {
		return Pushed{}, fmt.Errorf("pushing the layer: %w", err)
	}
	layers := []ocispec.Descriptor{layer}
	if a.ExtraLayer {
		extra := []byte("an extra layer")
		d := content.NewDescriptorFromBytes(a.LayerMediaType, extra)
		if err := repo.Push(ctx, d, bytes.NewReader(extra)); err != nil {
			return Pushed{}, err
		}
		layers = append(layers, d)
	}
	annotations := map[string]string{ocispec.AnnotationCreated: created}
	if a.VirtualSize > 0 {
		annotations[AnnotationVirtualSize] = strconv.FormatInt(a.VirtualSize, 10)
	}
	maps.Copy(annotations, a.Annotations)
	desc, err := oras.PackManifest(ctx, repo, oras.PackManifestVersion1_1, artifactType,
		oras.PackManifestOptions{Layers: layers, ManifestAnnotations: annotations})
	if err != nil {
		return Pushed{}, fmt.Errorf("pushing the manifest: %w", err)
	}
	// An index entry carries the artifact type, so a reader can pick it.
	desc.ArtifactType = artifactType
	if err := repo.Tag(ctx, desc, a.Tag); err != nil {
		return Pushed{}, err
	}
	return Pushed{Reference: fmt.Sprintf("%s/%s:%s", r.Host, a.Repository, a.Tag), Descriptor: desc}, nil
}

// PushIndex pushes an OCI image index of manifests (all in repository) under
// tag.
func (r *Registry) PushIndex(ctx context.Context, repository, tag string, manifests ...Pushed) (Pushed, error) {
	repo, err := r.repository(repository)
	if err != nil {
		return Pushed{}, err
	}
	idx := ocispec.Index{MediaType: ocispec.MediaTypeImageIndex}
	idx.SchemaVersion = 2
	for _, m := range manifests {
		idx.Manifests = append(idx.Manifests, m.Descriptor)
	}
	b, err := json.Marshal(idx)
	if err != nil {
		return Pushed{}, err
	}
	desc, err := oras.TagBytes(ctx, repo, ocispec.MediaTypeImageIndex, b, tag)
	if err != nil {
		return Pushed{}, err
	}
	return Pushed{Reference: fmt.Sprintf("%s/%s:%s", r.Host, repository, tag), Descriptor: desc}, nil
}

// Fixture is a disk pushed in one format and compression.
type Fixture struct {
	// Name is "<format>" or "<format>+<compression>".
	Name string
	// Reference is host/repository:tag; Digest the manifest's digest.
	Reference, Digest string
	// MediaType is the layer's media type.
	MediaType string
	// Raw is the disk's raw content.
	Raw []byte
}

// PushDisk pushes raw as format ("raw" or "qcow2") with compression ("",
// "gzip" or "zstd"), tagged <format>[-<compression>] in repository.
func (r *Registry) PushDisk(ctx context.Context, repository string, raw []byte, format, compression string) (Fixture, error) {
	layer := raw
	if format == "qcow2" {
		var err error
		if layer, err = QCOW2(ctx, raw); err != nil {
			return Fixture{}, err
		}
	} else if format != "raw" {
		return Fixture{}, fmt.Errorf("unknown disk format %q", format)
	}
	layer, err := Compress(layer, compression)
	if err != nil {
		return Fixture{}, err
	}
	name, tag := format, format
	mediaType := ArtifactType + "." + format
	if compression != "" {
		name, tag = format+"+"+compression, format+"-"+compression
		mediaType += "+" + compression
	}
	p, err := r.Push(ctx, Artifact{Repository: repository, Tag: tag, LayerMediaType: mediaType, Layer: layer, VirtualSize: int64(len(raw))})
	if err != nil {
		return Fixture{}, err
	}
	return Fixture{Name: name, Reference: p.Reference, Digest: p.Descriptor.Digest.String(), MediaType: mediaType, Raw: raw}, nil
}

// PushAll pushes raw in the six variants spec §6 names: raw and qcow2, each
// plain, gzip and zstd.
func (r *Registry) PushAll(ctx context.Context, repository string, raw []byte) ([]Fixture, error) {
	var out []Fixture
	for _, format := range []string{"raw", "qcow2"} {
		for _, compression := range []string{"", "gzip", "zstd"} {
			f, err := r.PushDisk(ctx, repository, raw, format, compression)
			if err != nil {
				return nil, fmt.Errorf("pushing %s %s: %w", format, compression, err)
			}
			out = append(out, f)
		}
	}
	return out, nil
}

// QCOW2Backed returns an empty qcow2 of size bytes whose backing file is
// backing, in format raw: a host path, a json: filename or a URL such as
// nbd://. qemu-img does not open it here (-u). An importer that follows it
// reads backing's bytes into the volume: the fixture of an attack.
func QCOW2Backed(ctx context.Context, backing string, size int64) ([]byte, error) {
	return qcow2Of(ctx, func(dir, out string) [][]string {
		return [][]string{{"create", "-q", "-f", "qcow2", "-u", "-b", backing, "-F", "raw", out, strconv.FormatInt(size, 10)}}
	})
}

// QCOW2DataFile returns an empty qcow2 of size bytes whose external data
// file is path; raw sets data_file_raw, so the data file is the guest disk
// itself. `qemu-img create` would truncate path, so the image is created
// with a scratch data file and then amended to name path.
func QCOW2DataFile(ctx context.Context, path string, size int64, raw bool) ([]byte, error) {
	return qcow2Of(ctx, func(dir, out string) [][]string {
		opts := "data_file=" + filepath.Join(dir, "data")
		if raw {
			opts += ",data_file_raw=on"
		}
		return [][]string{
			{"create", "-q", "-f", "qcow2", "-o", opts, out, strconv.FormatInt(size, 10)},
			{"amend", "-f", "qcow2", "-o", "data_file=" + strings.ReplaceAll(path, ",", ",,"), out},
		}
	})
}

// QCOW2Sparse returns an empty qcow2 of size bytes.
func QCOW2Sparse(ctx context.Context, size int64) ([]byte, error) {
	return qcow2Of(ctx, func(dir, out string) [][]string {
		return [][]string{{"create", "-q", "-f", "qcow2", out, strconv.FormatInt(size, 10)}}
	})
}

// qcow2Of runs the qemu-img commands steps returns for a scratch directory
// and output file, and returns the output file.
func qcow2Of(ctx context.Context, steps func(dir, out string) [][]string) ([]byte, error) {
	dir, err := os.MkdirTemp("", "ocitest-qcow2-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	out := filepath.Join(dir, "disk.qcow2")
	for _, args := range steps(dir, out) {
		if b, err := exec.CommandContext(ctx, "qemu-img", args...).CombinedOutput(); err != nil {
			return nil, fmt.Errorf("qemu-img %s: %w: %s", args[0], err, b)
		}
	}
	return os.ReadFile(out)
}

// ZstdWindow wraps b in a zstd frame that declares a window of window bytes
// (a power of two from 1 KiB to 2 GiB), in raw (stored) blocks: a decoder
// must reserve that window whatever b's size. Encoders shrink the window to
// the content, so the frame is written by hand (RFC 8878 §3.1.1).
func ZstdWindow(b []byte, window int) ([]byte, error) {
	exp := bits.Len(uint(window)) - 1 - 10
	if window&(window-1) != 0 || exp < 0 || exp > 21 {
		return nil, fmt.Errorf("window %d is not a power of two from 1 KiB to 2 GiB", window)
	}
	const maxBlock = 128 << 10
	// Magic; Frame_Header_Descriptor 0 (no single segment, content size,
	// checksum or dictionary); Window_Descriptor with mantissa 0.
	out := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00, byte(exp << 3)}
	for {
		n := min(len(b), maxBlock)
		last := 0
		if n == len(b) {
			last = 1
		}
		// Block_Header: Last_Block, Block_Type 0 (raw), Block_Size.
		h := n<<3 | last
		out = append(out, byte(h), byte(h>>8), byte(h>>16))
		out = append(out, b[:n]...)
		if b = b[n:]; last == 1 {
			return out, nil
		}
	}
}

// QCOW2Encrypted returns an empty qcow2 of size bytes encrypted with LUKS
// under a made-up secret.
func QCOW2Encrypted(ctx context.Context, size int64) ([]byte, error) {
	return qcow2Of(ctx, func(dir, out string) [][]string {
		return [][]string{{
			"create", "-q", "-f", "qcow2", "--object", "secret,id=sec0,data=ectobase-test",
			"-o", "encrypt.format=luks,encrypt.key-secret=sec0", out, strconv.FormatInt(size, 10),
		}}
	})
}

// MarkCorrupt returns a copy of qcow2 with the corrupt bit set: bit 1 of
// the header's incompatible features, the big-endian 64-bit word at offset
// 72 (qcow2 version 3).
func MarkCorrupt(qcow2 []byte) []byte {
	out := bytes.Clone(qcow2)
	out[79] |= 1 << 1
	return out
}

// QCOW2BadCompressedData returns a compressed qcow2 of size bytes whose
// metadata is sound and whose compressed cluster data is not: `qemu-img
// info` and `qemu-img check` (which reads only metadata) pass it, and
// `qemu-img convert` fails to decompress it.
func QCOW2BadCompressedData(ctx context.Context, size int) ([]byte, error) {
	b, err := qcow2Of(ctx, func(dir, out string) [][]string {
		raw := filepath.Join(dir, "disk.raw")
		line := []byte("an ectobase disk that compresses well\n")
		if err := os.WriteFile(raw, bytes.Repeat(line, size/len(line)+1)[:size], 0o600); err != nil {
			return [][]string{{"--error", err.Error()}}
		}
		return [][]string{{"convert", "-q", "-f", "raw", "-O", "qcow2", "-c", raw, out}}
	})
	if err != nil {
		return nil, err
	}
	// The compressed clusters follow the metadata, at the file's end.
	n := min(2048, len(b)/4)
	for i := len(b) - n; i < len(b); i++ {
		b[i] = 0xff
	}
	return b, nil
}

// ZstdSkippable returns n bytes (at least 8) of zstd that decompress to
// nothing: one skippable frame (RFC 8878 §3.1.2). A decoder reads it all
// and outputs no byte.
func ZstdSkippable(n int) []byte {
	out := make([]byte, n)
	binary.LittleEndian.PutUint32(out[0:], 0x184d2a50)
	binary.LittleEndian.PutUint32(out[4:], uint32(n-8))
	return out
}
