// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package ocidisk reads an ectobase OCI disk artifact (core's
// docs/oci-disk-artifact.md): it resolves a reference, validates the
// artifact, and streams its disk image, decompressed and verified against
// the layer's digest.
//
// Errors never contain credentials: they name references, digests and
// media types only.
package ocidisk

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/retry"
)

const (
	// ArtifactType is the ectobase disk artifact type.
	ArtifactType = "application/vnd.ectobase.disk.v1"
	// MediaTypeRaw and MediaTypeQCOW2 are the disk layer media types,
	// optionally suffixed +gzip or +zstd.
	MediaTypeRaw   = ArtifactType + ".raw"
	MediaTypeQCOW2 = ArtifactType + ".qcow2"
	// AnnotationVirtualSize is the manifest annotation with the size, in
	// bytes, the disk expands to.
	AnnotationVirtualSize = "dev.ectobase.disk.virtual-size"

	// maxManifestSize bounds a manifest or index read, as registries do.
	maxManifestSize = 4 << 20
	// maxZstdWindow caps the window a zstd layer may declare: the decoder
	// allocates it whatever the layer's size. 128 MiB admits `zstd --long`
	// (2^27). gzip's window is fixed at 32 KiB.
	maxZstdWindow = 128 << 20
)

// Format is a disk image format.
type Format string

const (
	FormatRaw   Format = "raw"
	FormatQCOW2 Format = "qcow2"
)

// Compression is a layer compression.
type Compression string

const (
	CompressionNone Compression = ""
	CompressionGzip Compression = "gzip"
	CompressionZstd Compression = "zstd"
)

// ParseMediaType returns the format and compression of a disk layer media
// type.
func ParseMediaType(mediaType string) (Format, Compression, error) {
	base, comp, suffixed := strings.Cut(mediaType, "+")
	var f Format
	switch base {
	case MediaTypeRaw:
		f = FormatRaw
	case MediaTypeQCOW2:
		f = FormatQCOW2
	default:
		return "", "", fmt.Errorf("layer media type %q is not an ectobase disk", mediaType)
	}
	switch c := Compression(comp); {
	case !suffixed:
		return f, CompressionNone, nil
	case c == CompressionGzip || c == CompressionZstd:
		return f, c, nil
	default:
		return "", "", fmt.Errorf("layer media type %q: unknown compression %q", mediaType, comp)
	}
}

// Auth is a registry's credentials: Username and Password, or IdentityToken.
type Auth struct {
	Username, Password, IdentityToken string
}

// Options configure Resolve.
type Options struct {
	// Auth is the registry's credentials; nil pulls anonymously.
	Auth *Auth
	// PlainHTTP lists registries (host:port) reached over plain HTTP.
	PlainHTTP []string
	// Client is the HTTP client. Default: oras-go's retrying client.
	Client *http.Client
	// IdleTimeout is how long a layer download may receive nothing before
	// it fails with ErrStalled. Zero waits forever.
	IdleTimeout time.Duration
}

// Artifact is a resolved and validated disk artifact.
type Artifact struct {
	// Reference is the reference it was resolved from.
	Reference string
	// Resolved is what the reference, or the digest, resolved to: the
	// manifest, or the index Manifest was picked from. Its digest pins the
	// same artifact in a later Resolve.
	Resolved ocispec.Descriptor
	// Manifest is the image manifest's descriptor.
	Manifest ocispec.Descriptor
	// Layer is the disk layer's descriptor.
	Layer       ocispec.Descriptor
	Format      Format
	Compression Compression
	// VirtualSize is the annotated size the disk expands to.
	VirtualSize int64

	repo *remote.Repository
	idle time.Duration
}

// Resolve resolves reference (with digest, when set, pinning the manifest),
// and validates the artifact: its type, its one layer's media type and its
// virtual-size annotation. An image index resolves to the one manifest in it
// whose artifactType is ArtifactType.
func Resolve(ctx context.Context, reference, digest string, opts Options) (*Artifact, error) {
	ref, err := registry.ParseReference(reference)
	if err != nil {
		return nil, fmt.Errorf("parsing reference %q: %w", reference, err)
	}
	target := ref.Reference
	if digest != "" {
		target = digest
	}
	if target == "" {
		return nil, fmt.Errorf("reference %q names no tag or digest", reference)
	}
	hc := opts.Client
	if hc == nil {
		hc = retry.DefaultClient
	}
	ac := &auth.Client{Client: hc, Cache: auth.NewCache()}
	if a := opts.Auth; a != nil {
		ac.Credential = auth.StaticCredential(ref.Host(), auth.Credential{
			Username: a.Username, Password: a.Password, RefreshToken: a.IdentityToken,
		})
	}
	repo := &remote.Repository{Reference: ref, Client: ac, PlainHTTP: slices.Contains(opts.PlainHTTP, ref.Registry)}

	desc, err := repo.Resolve(ctx, target)
	if err != nil {
		return nil, fmt.Errorf("resolving %s: %w", reference, err)
	}
	resolved := desc
	if desc.MediaType == ocispec.MediaTypeImageIndex {
		if desc, err = pickManifest(ctx, repo, desc); err != nil {
			return nil, fmt.Errorf("%s: %w", reference, err)
		}
	}
	if desc.MediaType != ocispec.MediaTypeImageManifest {
		return nil, fmt.Errorf("%s resolves to %q, not an OCI image manifest", reference, desc.MediaType)
	}
	var m ocispec.Manifest
	if err := fetchJSON(ctx, repo, desc, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", reference, err)
	}
	if m.ArtifactType != ArtifactType {
		return nil, fmt.Errorf("%s: artifact type %q, want %s", reference, m.ArtifactType, ArtifactType)
	}
	if len(m.Layers) != 1 {
		return nil, fmt.Errorf("%s: %d layers, want exactly one", reference, len(m.Layers))
	}
	format, compression, err := ParseMediaType(m.Layers[0].MediaType)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", reference, err)
	}
	vs, ok := m.Annotations[AnnotationVirtualSize]
	if !ok {
		return nil, fmt.Errorf("%s: the manifest has no %s annotation", reference, AnnotationVirtualSize)
	}
	size, err := strconv.ParseInt(vs, 10, 64)
	if err != nil || size <= 0 {
		return nil, fmt.Errorf("%s: annotation %s=%q is not a positive byte count", reference, AnnotationVirtualSize, vs)
	}
	return &Artifact{
		Reference: reference, Resolved: resolved, Manifest: desc, Layer: m.Layers[0],
		Format: format, Compression: compression, VirtualSize: size, repo: repo, idle: opts.IdleTimeout,
	}, nil
}

// pickManifest returns the one manifest of index desc whose artifactType is
// ArtifactType: the entry's artifactType when it has one, else the
// manifest's own.
func pickManifest(ctx context.Context, repo *remote.Repository, desc ocispec.Descriptor) (ocispec.Descriptor, error) {
	var idx ocispec.Index
	if err := fetchJSON(ctx, repo, desc, &idx); err != nil {
		return ocispec.Descriptor{}, err
	}
	var found []ocispec.Descriptor
	for _, m := range idx.Manifests {
		artifactType := m.ArtifactType
		if artifactType == "" && m.MediaType == ocispec.MediaTypeImageManifest {
			var mf ocispec.Manifest
			if err := fetchJSON(ctx, repo, m, &mf); err != nil {
				return ocispec.Descriptor{}, err
			}
			artifactType = mf.ArtifactType
		}
		if artifactType == ArtifactType {
			found = append(found, m)
		}
	}
	if len(found) != 1 {
		return ocispec.Descriptor{}, fmt.Errorf("the index lists %d manifests of artifact type %s, want exactly one", len(found), ArtifactType)
	}
	return found[0], nil
}

// fetchJSON fetches a manifest or index and decodes it; the content is
// checked against desc's digest and size.
func fetchJSON(ctx context.Context, repo *remote.Repository, desc ocispec.Descriptor, v any) error {
	if desc.Size > maxManifestSize {
		return fmt.Errorf("manifest %s is %d bytes, more than %d", desc.Digest, desc.Size, maxManifestSize)
	}
	b, err := content.FetchAll(ctx, repo, desc)
	if err != nil {
		return fmt.Errorf("fetching %s: %w", desc.Digest, err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("decoding %s: %w", desc.Digest, err)
	}
	return nil
}

// ErrStalled: the registry sent no data for Options.IdleTimeout during a
// layer download. The download is abandoned; a retry may succeed.
var ErrStalled = errors.New("the registry sent no data for too long")

// Open streams the disk image: the layer, decompressed. Reading it to the
// end also checks the layer's size and digest; a mismatch is the last read's
// error. A download that receives nothing for Options.IdleTimeout, from the
// request on, fails with an error wrapping ErrStalled. Close it.
func (a *Artifact) Open(ctx context.Context) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	wd := newWatchdog(a.idle, func() { cancel(ErrStalled) })
	stop := func() { wd.stop(); cancel(nil) }
	body, err := a.repo.Fetch(ctx, a.Layer)
	if err != nil {
		stop()
		return nil, fmt.Errorf("fetching layer %s: %w", a.Layer.Digest, stalled(ctx, err))
	}
	vr := content.NewVerifyReader(&watchedReader{r: body, wd: wd, ctx: ctx}, a.Layer)
	d := &diskReader{vr: vr, body: body, stop: stop}
	switch a.Compression {
	case CompressionNone:
		d.r = vr
	case CompressionGzip:
		gz, err := gzip.NewReader(vr)
		if err != nil {
			_ = d.Close()
			return nil, fmt.Errorf("layer %s: %w", a.Layer.Digest, err)
		}
		d.r, d.closeDec = gz, func() { _ = gz.Close() }
	case CompressionZstd:
		zr, err := zstd.NewReader(vr, zstd.WithDecoderMaxWindow(maxZstdWindow), zstd.WithDecoderConcurrency(1))
		if err != nil {
			_ = d.Close()
			return nil, fmt.Errorf("layer %s: %w", a.Layer.Digest, err)
		}
		d.r, d.closeDec = zr, zr.Close
	}
	return d, nil
}

// stalled returns ErrStalled for an error caused by the watchdog's cancel.
func stalled(ctx context.Context, err error) error {
	if errors.Is(context.Cause(ctx), ErrStalled) {
		return ErrStalled
	}
	return err
}

// watchdog calls fire after idle without a kick; a zero idle never fires.
type watchdog struct {
	t    *time.Timer
	idle time.Duration
}

func newWatchdog(idle time.Duration, fire func()) *watchdog {
	if idle <= 0 {
		return &watchdog{}
	}
	return &watchdog{t: time.AfterFunc(idle, fire), idle: idle}
}

func (w *watchdog) kick() {
	if w.t != nil {
		w.t.Reset(w.idle)
	}
}

func (w *watchdog) stop() {
	if w.t != nil {
		w.t.Stop()
	}
}

// watchedReader kicks the watchdog on every read that returns data, and
// reports the read the watchdog cut short as ErrStalled.
type watchedReader struct {
	r   io.Reader
	wd  *watchdog
	ctx context.Context
}

func (w *watchedReader) Read(p []byte) (int, error) {
	n, err := w.r.Read(p)
	if n > 0 {
		w.wd.kick()
	}
	if err != nil && !errors.Is(err, io.EOF) {
		err = stalled(w.ctx, err)
	}
	return n, err
}

// diskReader decompresses a layer and verifies it at the end.
type diskReader struct {
	r        io.Reader
	vr       *content.VerifyReader
	body     io.Closer
	closeDec func()
	stop     func()
	verified bool
}

func (d *diskReader) Read(p []byte) (int, error) {
	n, err := d.r.Read(p)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		// A layer cut short, or a compressed stream ending early: an error,
		// never to be taken for the end of the disk (io.ReadFull reports a
		// short final read the same way), which would skip the digest check.
		return n, fmt.Errorf("the layer ends early: %v", err)
	}
	if errors.Is(err, io.EOF) && !d.verified {
		d.verified = true
		// The decompressor may stop before the layer's end: drain it, then
		// check its size and digest.
		if _, derr := io.Copy(io.Discard, d.vr); derr != nil {
			return n, fmt.Errorf("reading the layer: %w", derr)
		}
		if verr := d.vr.Verify(); verr != nil {
			return n, fmt.Errorf("the layer does not match its descriptor: %w", verr)
		}
		// Downloaded: the watchdog has nothing left to watch.
		d.stop()
	}
	return n, err
}

func (d *diskReader) Close() error {
	if d.closeDec != nil {
		d.closeDec()
	}
	err := d.body.Close()
	d.stop()
	return err
}
