// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package ocidisk reads an ectobase OCI disk artifact (core's
// docs/oci-disk-artifact.md): it resolves a reference, validates the
// artifact, and streams its disk image, decompressed and verified against
// the layer's digest.
//
// Errors never contain credentials: they name references, digests and
// media types only. An error that wraps ErrInvalid is the artifact's own
// fault (it is malformed, truncated, or inconsistent with its manifest);
// any other is a failure to reach or read it.
package ocidisk

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"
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
	// AllowedHosts, when set, are the only hosts a request may go to:
	// "host" (any port) or "host:port". Every request is checked: the
	// reference's registry, a redirect's target (e.g. a blob store), a token
	// service. Others fail with ErrNotAllowed.
	AllowedHosts []string
	// IdleTimeout is how long a layer download may receive nothing before
	// it fails with ErrStalled. Zero waits forever.
	IdleTimeout time.Duration
	// MinThroughput, in bytes per second, when positive, is the least a
	// layer download must average over every ThroughputWindow after
	// ThroughputGrace, else it fails with ErrTooSlow: a registry that sends
	// a byte now and then never idles, and would hold its import for as long
	// as it likes.
	MinThroughput int64
	// ThroughputWindow is the window MinThroughput is averaged over.
	// Default one minute.
	ThroughputWindow time.Duration
	// ThroughputGrace is how long after the request the first window
	// starts: a connection's slow start, a blob store's redirect.
	ThroughputGrace time.Duration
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
	rate rate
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
	if !hostAllowed(opts.AllowedHosts, ref.Registry) {
		return nil, &policyError{fmt.Errorf("registry %s is not allowed", ref.Registry)}
	}
	hc := opts.Client
	if hc == nil {
		hc = retry.DefaultClient
	}
	if len(opts.AllowedHosts) > 0 {
		// Outside the retrying transport: a refusal is not retried.
		filtered := *hc
		filtered.Transport = &hostFilter{allowed: opts.AllowedHosts, base: hc.Transport}
		hc = &filtered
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
		return nil, fmt.Errorf("resolving %s: %w", reference, transport(err))
	}
	resolved := desc
	if desc.MediaType == ocispec.MediaTypeImageIndex {
		if desc, err = pickManifest(ctx, repo, desc); err != nil {
			return nil, fmt.Errorf("%s: %w", reference, err)
		}
	}
	if desc.MediaType != ocispec.MediaTypeImageManifest {
		return nil, notDiskf("%s resolves to %q, not an OCI image manifest", reference, desc.MediaType)
	}
	var m ocispec.Manifest
	if err := fetchJSON(ctx, repo, desc, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", reference, err)
	}
	if m.ArtifactType != ArtifactType {
		return nil, notDiskf("%s: artifact type %q, want %s", reference, m.ArtifactType, ArtifactType)
	}
	// From here on it is an ectobase disk artifact: what is wrong with it
	// is ErrInvalid.
	if len(m.Layers) != 1 {
		return nil, invalidf("%s: %d layers, want exactly one", reference, len(m.Layers))
	}
	format, compression, err := ParseMediaType(m.Layers[0].MediaType)
	if err != nil {
		return nil, invalidf("%s: %w", reference, err)
	}
	vs, ok := m.Annotations[AnnotationVirtualSize]
	if !ok {
		return nil, invalidf("%s: the manifest has no %s annotation", reference, AnnotationVirtualSize)
	}
	size, err := strconv.ParseInt(vs, 10, 64)
	if err != nil || size <= 0 {
		return nil, invalidf("%s: annotation %s=%q is not a positive byte count", reference, AnnotationVirtualSize, vs)
	}
	return &Artifact{
		Reference: reference, Resolved: resolved, Manifest: desc, Layer: m.Layers[0],
		Format: format, Compression: compression, VirtualSize: size, repo: repo, idle: opts.IdleTimeout,
		rate: rate{min: opts.MinThroughput, window: opts.ThroughputWindow, grace: opts.ThroughputGrace},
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
	switch len(found) {
	case 0:
		return ocispec.Descriptor{}, notDiskf("the index lists no manifest of artifact type %s", ArtifactType)
	case 1:
	default:
		return ocispec.Descriptor{}, invalidf("the index lists %d manifests of artifact type %s, want exactly one", len(found), ArtifactType)
	}
	return found[0], nil
}

// fetchJSON fetches a manifest or index and decodes it; the content is
// checked against desc's digest and size.
func fetchJSON(ctx context.Context, repo *remote.Repository, desc ocispec.Descriptor, v any) error {
	if desc.Size > maxManifestSize {
		return notDiskf("manifest %s is more than %d bytes", desc.Digest, maxManifestSize)
	}
	b, err := content.FetchAll(ctx, repo, desc)
	if err != nil {
		return fmt.Errorf("fetching %s: %w", desc.Digest, transport(err))
	}
	if err := json.Unmarshal(b, v); err != nil {
		return notDiskf("decoding %s: %w", desc.Digest, err)
	}
	return nil
}

// ErrInvalid is wrapped by the errors that blame the artifact itself: a
// malformed manifest (of the ectobase artifact type), a layer that does not
// decompress, ends early, or does not match its digest or size. A registry
// that cannot be reached, refuses, lacks the reference or stops sending is
// not ErrInvalid.
var ErrInvalid = errors.New("not an acceptable disk artifact")

// invalidError marks err as ErrInvalid without changing its message.
type invalidError struct{ err error }

func (e *invalidError) Error() string        { return e.err.Error() }
func (e *invalidError) Unwrap() error        { return e.err }
func (e *invalidError) Is(target error) bool { return target == ErrInvalid }

func invalid(err error) error { return &invalidError{err} }

func invalidf(format string, args ...any) error { return invalid(fmt.Errorf(format, args...)) }

// ErrStalled: the registry sent no data for Options.IdleTimeout during a
// layer download. The download is abandoned; a retry may succeed. It is
// also ErrTransport.
var ErrStalled error = &transportError{errors.New("the registry sent no data for too long")}

// ErrTooSlow: a layer download averaged less than Options.MinThroughput
// over a window. The download is abandoned; a retry may succeed. It is
// also ErrTransport.
var ErrTooSlow error = &transportError{errors.New("the registry sent the layer too slowly (under the minimum throughput)")}

// ErrTransport is wrapped by the errors of the network or the registry's
// service rather than of the artifact: a connection refused, reset or cut
// short (a body shorter than its Content-Length), a timeout, a stalled
// download, a 5xx or 429 answer. A retry may succeed. Such an error never
// wraps io.EOF or io.ErrUnexpectedEOF, so that no reader takes it for the
// end of the disk.
var ErrTransport = errors.New("the registry could not be reached or stopped answering")

// transportError marks err as ErrTransport, keeping its message but not
// its chain.
type transportError struct{ err error }

func (e *transportError) Error() string        { return e.err.Error() }
func (e *transportError) Is(target error) bool { return target == ErrTransport }

// transport marks err as ErrTransport when the network or the registry's
// service failed it.
func transport(err error) error {
	if err == nil || errors.Is(err, ErrTransport) || errors.Is(err, ErrNotAllowed) || !isTransient(err) {
		return err
	}
	return &transportError{err}
}

// isTransient reports whether err is a failure of the network or of the
// registry's service.
func isTransient(err error) bool {
	// An *url.Error is a net.Error whatever its cause: judge the cause.
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	var ne net.Error
	var er *errcode.ErrorResponse
	switch {
	case errors.As(err, &ne), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, context.DeadlineExceeded):
		return true
	case errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE),
		errors.Is(err, syscall.ETIMEDOUT), errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH):
		return true
	case errors.As(err, &er):
		return er.StatusCode >= 500 || er.StatusCode == http.StatusTooManyRequests
	}
	return false
}

// Open streams the disk image: the layer, decompressed. Reading it to the
// end also checks the layer's size and digest; a mismatch is the last read's
// error. A download that receives nothing for Options.IdleTimeout, from the
// request on, fails with an error wrapping ErrStalled; one under
// Options.MinThroughput, with ErrTooSlow. Close it.
func (a *Artifact) Open(ctx context.Context) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	wd := newWatchdog(a.idle, a.rate, func(cause error) { cancel(cause) })
	stop := func() { wd.stop(); cancel(nil) }
	body, err := a.repo.Fetch(ctx, a.Layer)
	if err != nil {
		stop()
		return nil, fmt.Errorf("fetching layer %s: %w", a.Layer.Digest, transport(stalled(ctx, err)))
	}
	return openLayer(ctx, body, a.Layer, a.Compression, wd, stop)
}

// openLayer decompresses and verifies the layer body, which ctx's
// download fetches under the watchdog wd. stop ends the download.
func openLayer(ctx context.Context, body io.ReadCloser, layer ocispec.Descriptor, compression Compression, wd *watchdog, stop func()) (io.ReadCloser, error) {
	w := &watchedReader{r: body, wd: wd, ctx: ctx}
	vr := content.NewVerifyReader(w, layer)
	d := &diskReader{vr: vr, body: body, stop: stop, fetch: w}
	switch compression {
	case CompressionNone:
		d.r = vr
	case CompressionGzip:
		gz, err := gzip.NewReader(vr)
		if err != nil {
			_ = d.Close()
			return nil, d.classify(fmt.Errorf("layer %s: %w", layer.Digest, err))
		}
		d.r, d.closeDec = gz, func() { _ = gz.Close() }
	case CompressionZstd:
		zr, err := zstd.NewReader(vr, zstd.WithDecoderMaxWindow(maxZstdWindow), zstd.WithDecoderConcurrency(1))
		if err != nil {
			_ = d.Close()
			return nil, fmt.Errorf("layer %s: %w", layer.Digest, err)
		}
		d.r, d.closeDec = zr, zr.Close
	}
	return d, nil
}

// stalled returns the watchdog's cause, ErrStalled or ErrTooSlow, for an
// error caused by its cancel.
func stalled(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); errors.Is(cause, ErrStalled) || errors.Is(cause, ErrTooSlow) {
		return cause
	}
	return err
}

// rate is a download's throughput floor (Options.MinThroughput).
type rate struct {
	min           int64
	window, grace time.Duration
}

// watchdog fires ErrStalled after idle without a kick (a zero idle never
// does), and ErrTooSlow when a window after the grace received less than
// the floor's bytes (a zero floor never does).
type watchdog struct {
	t     *time.Timer
	idle  time.Duration
	bytes atomic.Int64
	done  chan struct{}
	once  sync.Once
}

func newWatchdog(idle time.Duration, r rate, fire func(cause error)) *watchdog {
	w := &watchdog{idle: idle, done: make(chan struct{})}
	if idle > 0 {
		w.t = time.AfterFunc(idle, func() { fire(ErrStalled) })
	}
	if r.min > 0 {
		window := r.window
		if window <= 0 {
			window = time.Minute
		}
		floor := int64(float64(r.min) * window.Seconds())
		go func() {
			select {
			case <-w.done:
				return
			case <-time.After(r.grace):
			}
			t := time.NewTicker(window)
			defer t.Stop()
			last := w.bytes.Load()
			for {
				select {
				case <-w.done:
					return
				case <-t.C:
				}
				cur := w.bytes.Load()
				if cur-last < floor {
					fire(ErrTooSlow)
					return
				}
				last = cur
			}
		}()
	}
	return w
}

// kick records n bytes received.
func (w *watchdog) kick(n int) {
	w.bytes.Add(int64(n))
	if w.t != nil {
		w.t.Reset(w.idle)
	}
}

func (w *watchdog) stop() {
	if w.t != nil {
		w.t.Stop()
	}
	w.once.Do(func() { close(w.done) })
}

// watchedReader kicks the watchdog on every read that returns data, and
// reports the read the watchdog cut short as its cause (ErrStalled,
// ErrTooSlow). Any other error of the body (a reset, a body shorter than
// its Content-Length) is a lost download, an ErrTransport, which it
// remembers.
type watchedReader struct {
	r      io.Reader
	wd     *watchdog
	ctx    context.Context
	failed atomic.Bool
}

func (w *watchedReader) Read(p []byte) (int, error) {
	n, err := w.r.Read(p)
	if n > 0 {
		w.wd.kick(n)
	}
	if err != nil && err != io.EOF {
		w.failed.Store(true)
		if err = stalled(w.ctx, err); !errors.Is(err, ErrStalled) && !errors.Is(err, ErrTooSlow) {
			err = &transportError{fmt.Errorf("the download failed: %v", err)}
		}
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
	// fetch is the download, when it is watched: its failure is no
	// fault of the layer's.
	fetch *watchedReader
}

// classify marks err, a read error other than io.EOF, as ErrInvalid unless
// the download failed: then the decompressor, whatever it made of it, only
// passed the download's error on, and err is an ErrTransport.
func (d *diskReader) classify(err error) error {
	if errors.Is(err, ErrTransport) {
		return err
	}
	if d.fetch != nil && d.fetch.failed.Load() {
		return &transportError{err}
	}
	return invalid(err)
}

func (d *diskReader) Read(p []byte) (int, error) {
	n, err := d.r.Read(p)
	switch {
	case err == nil:
	case errors.Is(err, io.ErrUnexpectedEOF):
		// A layer cut short, or a compressed stream ending early: an error,
		// never to be taken for the end of the disk (io.ReadFull reports a
		// short final read the same way), which would skip the digest check.
		return n, d.classify(fmt.Errorf("the layer ends early: %v", err))
	case errors.Is(err, io.EOF):
		if d.verified {
			break
		}
		d.verified = true
		// The decompressor may stop before the layer's end: drain it, then
		// check its size and digest.
		if _, derr := io.Copy(io.Discard, d.vr); derr != nil {
			return n, d.classify(fmt.Errorf("reading the layer: %w", derr))
		}
		if verr := d.vr.Verify(); verr != nil {
			return n, invalid(fmt.Errorf("the layer does not match its descriptor: %w", verr))
		}
		// Downloaded: the watchdog has nothing left to watch.
		d.stop()
	default:
		// The decompressor's own error, or the download's.
		return n, d.classify(err)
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

// ErrNotDisk is wrapped by the errors that find that what a reference
// names is no ectobase disk artifact at all: no OCI manifest, another
// artifact type, a manifest too large or that does not decode. Unlike
// ErrInvalid, nothing says it was meant to be one.
var ErrNotDisk = errors.New("not an ectobase disk artifact")

type notDiskError struct{ err error }

func (e *notDiskError) Error() string        { return e.err.Error() }
func (e *notDiskError) Unwrap() error        { return e.err }
func (e *notDiskError) Is(target error) bool { return target == ErrNotDisk }

func notDiskf(format string, args ...any) error {
	return &notDiskError{fmt.Errorf(format, args...)}
}

// ErrNotAllowed is wrapped by the errors of a request to a host that
// Options.AllowedHosts does not list.
var ErrNotAllowed = errors.New("the host is not allowed")

type policyError struct{ err error }

func (e *policyError) Error() string        { return e.err.Error() }
func (e *policyError) Is(target error) bool { return target == ErrNotAllowed }

// hostFilter refuses every request to a host not in allowed.
type hostFilter struct {
	allowed []string
	base    http.RoundTripper
}

func (f *hostFilter) RoundTrip(req *http.Request) (*http.Response, error) {
	if !hostAllowed(f.allowed, req.URL.Host) {
		return nil, &policyError{fmt.Errorf("host %s is not allowed", req.URL.Host)}
	}
	base := f.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(req)
}

// hostAllowed reports whether host (host or host:port) is in allowed,
// whose entries are hosts (any port) or host:port. An empty allowed allows
// every host.
func hostAllowed(allowed []string, host string) bool {
	if len(allowed) == 0 {
		return true
	}
	host = strings.ToLower(host)
	name := host
	if h, _, err := net.SplitHostPort(host); err == nil {
		name = h
	}
	for _, a := range allowed {
		a = strings.ToLower(a)
		if a == host || a == name {
			return true
		}
	}
	return false
}
