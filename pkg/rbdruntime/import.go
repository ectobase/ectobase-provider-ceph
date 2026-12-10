// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote/errcode"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/pkg/ocidisk"
)

// writeChunk is how much of a raw disk is written at once: one RBD object.
const writeChunk = 4 << 20

// sourceError is an import failure caused by the source: the volume FAILS
// (Decision 14). reason is its ERI reason: SOURCE_TOO_LARGE, SOURCE_INVALID
// for a source that was read and is no acceptable disk, or none for a
// source that could not be pulled.
type sourceError struct {
	reason string
	err    error
}

func (e *sourceError) Error() string { return e.err.Error() }
func (e *sourceError) Unwrap() error { return e.err }

// sourceErr is a failure to pull the source, or, when ocidisk found the
// artifact itself at fault (ocidisk.ErrInvalid), SOURCE_INVALID. A failure
// of the network or of the registry's service (ocidisk.ErrTransport) is
// no answer about the source: it stays a transient error, which the
// attempt cap bounds.
func sourceErr(err error) error {
	if errors.Is(err, ocidisk.ErrTransport) {
		return err
	}
	if errors.Is(err, ocidisk.ErrInvalid) {
		return invalid(err)
	}
	return &sourceError{err: err}
}

// invalid is a source that is no acceptable disk: malformed, truncated,
// unsafe (a qcow2 with a backing or data file, encrypted, marked corrupt),
// or inconsistent with its annotation. SOURCE_INVALID.
func invalid(err error) error {
	return &sourceError{reason: eristatus.ReasonSourceInvalid, err: err}
}

func invalidf(format string, args ...any) error { return invalid(fmt.Errorf(format, args...)) }

func tooLarge(format string, args ...any) error {
	return &sourceError{reason: eristatus.ReasonSourceTooLarge, err: fmt.Errorf(format, args...)}
}

// sourceReader marks its read errors as the source's (see sourceErr),
// except a lost or stalled download, which the next attempt may complete.
type sourceReader struct{ r io.Reader }

func (s sourceReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err != nil && err != io.EOF {
		err = sourceErr(err)
	}
	return n, err
}

// childEnv is the environment of qemu-img: PATH only, so CEPH_* variables
// cannot override its conf (Decision 5).
func childEnv() []string { return []string{"PATH=" + os.Getenv("PATH")} }

func (r *Runtime) startImport(id string, src *volumeruntimev1alpha1.OCIImage) {
	r.imports.start(id, func(ctx context.Context) { r.runImport(ctx, id, src) })
}

// runImport imports src into volume id once. It never logs src's
// credentials.
func (r *Runtime) runImport(ctx context.Context, id string, src *volumeruntimev1alpha1.OCIImage) {
	log := r.log.With("volume", id, "reference", src.GetReference())
	c, ok, err := r.claimImport(ctx, id, src.GetReference())
	if err != nil {
		r.recoverFrom(err)
		if ctx.Err() == nil {
			log.Error("claiming the import", "error", err)
		}
		return
	}
	if !ok {
		return
	}
	log.Info("importing", "attempt", c.attempt)
	actx, cancel := context.WithTimeout(ctx, r.cfg.ImportTimeout)
	err = r.importOnce(actx, id, src, c)
	cancel()
	if ctx.Err() != nil {
		log.Info("import cancelled", "attempt", c.attempt)
		return
	}
	if errors.Is(actx.Err(), context.DeadlineExceeded) {
		// Whatever failed last, it failed because the attempt ran out of
		// time: a transient failure.
		err = fmt.Errorf("the attempt took longer than %v", r.cfg.ImportTimeout)
	}
	r.recoverFrom(err)
	r.finishImport(id, src.GetReference(), c.attempt, err, log)
}

// claim is an import attempt: the volume's size, the attempt's number, and
// the digest an earlier attempt resolved the source to, if any.
type claim struct {
	size     int64
	attempt  int
	resolved string
}

// claimImport starts an attempt: it returns false when the volume is no
// longer PROVISIONING.
func (r *Runtime) claimImport(ctx context.Context, id, reference string) (c claim, ok bool, err error) {
	err = r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil || rec.Phase != phaseProvisioning {
			return nil
		}
		// The previous attempt's user, if a crash left it: no qemu-img of
		// a superseded attempt writes on.
		if rec.ImportAttempts > 0 {
			if _, err := r.cluster.revokeEntity("client."+importUser(id, rec.ImportAttempts), id, r.cfg.BlocklistDuration); err != nil {
				return err
			}
		}
		rec.ImportAttempts++
		if rec.ImportAttempts > 1 {
			rec.Message = fmt.Sprintf("importing %s (attempt %d)", reference, rec.ImportAttempts)
		}
		c, ok = claim{size: rec.Requested, attempt: rec.ImportAttempts, resolved: rec.Resolved}, true
		return l.save(rec)
	})
	return c, ok, err
}

// finishImport records the attempt's outcome, unless a later attempt or a
// delete superseded it.
func (r *Runtime) finishImport(id, reference string, attempt int, ierr error, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.LockTimeout+10*time.Second)
	defer cancel()
	var se *sourceError
	final := false
	err := r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil || rec.Phase != phaseProvisioning || rec.ImportAttempts != attempt {
			return nil
		}
		switch {
		case ierr == nil:
			rec.Phase, rec.Message, rec.Reason = phaseReady, "", ""
		case errors.As(ierr, &se):
			rec.Phase, rec.Message, rec.Reason = phaseFailed, fmt.Sprintf("importing %s: %s", reference, publicError(ierr)), se.reason
		default:
			// The provider's side failed, or the network: transient, but
			// counted, so that a source that only ever fails this way still
			// ends.
			rec.FailedAttempts++
			if rec.FailedAttempts >= r.cfg.MaxImportAttempts {
				final = true
				rec.Phase, rec.Reason = phaseFailed, ""
				rec.Message = fmt.Sprintf("importing %s failed %d attempts; the last: %s", reference, rec.FailedAttempts, publicError(ierr))
				break
			}
			retry := time.Now().Add(importBackoff(r.cfg.ImportRetryBackoff, rec.FailedAttempts)).UTC().Truncate(time.Second)
			rec.RetryAfter = &retry
			rec.Message = fmt.Sprintf("import attempt %d of %s failed: %s; the next CreateVolume retries it, from %s", attempt, reference, publicError(ierr), retry.Format(time.RFC3339))
		}
		return l.save(rec)
	})
	switch {
	case err != nil:
		log.Error("recording the import's outcome", "attempt", attempt, "error", err)
	case ierr == nil:
		log.Info("imported", "attempt", attempt)
	default:
		log.Warn("import failed", "attempt", attempt, "permanent", se != nil || final, "error", ierr)
	}
}

// errSuperseded: a later attempt or a delete took the volume over; the
// attempt stops, and finishImport records nothing for it.
var errSuperseded = errors.New("a later import attempt or a delete superseded this one")

// pinResolved records the digest the source resolved to, while attempt is
// still the volume's latest.
func (r *Runtime) pinResolved(ctx context.Context, id string, attempt int, digest string) error {
	return r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil || rec.Phase != phaseProvisioning || rec.ImportAttempts != attempt {
			return errSuperseded
		}
		rec.Resolved = digest
		return l.save(rec)
	})
}

// importOnce resolves the source, recreates the image and writes the disk.
func (r *Runtime) importOnce(ctx context.Context, id string, src *volumeruntimev1alpha1.OCIImage, c claim) error {
	size := c.size
	opts := ocidisk.Options{
		PlainHTTP: r.cfg.PlainHTTPRegistries, AllowedHosts: r.cfg.AllowedRegistries, IdleTimeout: r.cfg.RegistryIdleTimeout,
		MinThroughput: max(r.cfg.ImportMinThroughput, 0), ThroughputWindow: r.cfg.ImportThroughputWindow, ThroughputGrace: r.cfg.ImportThroughputGrace,
	}
	if a := src.GetRegistryAuth(); a != nil {
		opts.Auth = &ocidisk.Auth{Username: a.GetUsername(), Password: a.GetPassword(), IdentityToken: a.GetIdentityToken()}
	}
	// A source without a digest is pinned to what its first attempt
	// resolved, so a moved tag cannot change a volume half-way.
	digest := src.GetDigest()
	if digest == "" {
		digest = c.resolved
	}
	// The resolution (the manifest, or an index and its manifest) is small:
	// a registry that sends none of it for RegistryIdleTimeout fails the
	// attempt, transiently.
	rctx, cancel := context.WithTimeout(ctx, r.cfg.RegistryIdleTimeout)
	art, err := ocidisk.Resolve(rctx, src.GetReference(), digest, opts)
	cancel()
	if err != nil {
		if ctx.Err() == nil && errors.Is(rctx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("resolving %s: the registry did not answer within %v", src.GetReference(), r.cfg.RegistryIdleTimeout)
		}
		return sourceErr(err)
	}
	if digest == "" {
		if err := r.pinResolved(ctx, id, c.attempt, art.Resolved.Digest.String()); err != nil {
			return err
		}
	}
	if art.VirtualSize > size {
		return tooLarge("the disk is %d bytes, larger than the volume's %d", art.VirtualSize, size)
	}
	// The download reads the layer up to its descriptor's size, and no
	// further; but that size is the tenant's, and bytes that decompress to
	// nothing (zstd skippable frames, empty gzip members) never idle.
	if limit := maxLayerSize(size); art.Layer.Size > limit {
		return tooLarge("the layer is more than %d bytes, more than a %d-byte volume's disk can take", limit, size)
	}
	ioctx, err := r.cluster.ioctx(id)
	if err != nil {
		return err
	}
	defer ioctx.Destroy()
	if err := createImage(ioctx.IOContext, size); err != nil {
		return fmt.Errorf("recreating the image: %w", err)
	}
	disk, err := art.Open(ctx)
	if err != nil {
		return sourceErr(err)
	}
	defer func() { _ = disk.Close() }()
	switch art.Format {
	case ocidisk.FormatQCOW2:
		return r.convertQCOW2(ctx, ioctx.IOContext, id, c.attempt, sourceReader{disk}, art.VirtualSize, size)
	default:
		return writeRaw(ioctx.IOContext, sourceReader{disk}, art.VirtualSize)
	}
}

// writeRaw streams a raw disk into the fresh image, skipping zero chunks.
func writeRaw(ioctx *rados.IOContext, disk io.Reader, virtualSize int64) error {
	img, err := rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		return fmt.Errorf("opening the image: %w", err)
	}
	defer func() { _ = img.Close() }()
	buf := make([]byte, writeChunk)
	var off int64
	for {
		n, rerr := fill(disk, buf)
		if n > 0 {
			if off+int64(n) > virtualSize {
				return invalidf("the raw disk is longer than its annotated %d bytes", virtualSize)
			}
			if !allZero(buf[:n]) {
				if _, err := img.WriteAt(buf[:n], off); err != nil {
					return fmt.Errorf("writing the image at %d: %w", off, err)
				}
			}
			off += int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return rerr
		}
	}
	if off != virtualSize {
		return invalidf("the raw disk is %d bytes, its annotation says %d", off, virtualSize)
	}
	if err := img.Flush(); err != nil {
		return fmt.Errorf("flushing the image: %w", err)
	}
	return nil
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// The limits qemu-img runs under. QEMU advises running qemu-img on an
// untrusted image with CPU-time and address-space limits: a crafted image
// can make it spin or allocate without bound. util-linux's prlimit sets them
// (and disables core dumps) and then execs qemu-img, so they hold from its
// first instruction.
const (
	// inspectCPU and inspectAS bound qemu-img info, which reads only the
	// image's header.
	inspectCPU = 30 * time.Second
	inspectAS  = 1 << 30
	// convertAS bounds qemu-img convert, which also runs librbd and
	// librados with their threads and caches.
	convertAS = 4 << 30
)

// convertCPU bounds qemu-img convert's CPU time for a volume of size bytes:
// two minutes, plus a second per 16 MiB the disk can hold (decompressing
// qcow2's compressed clusters at less than 16 MiB/s would be slow even for
// zlib).
func convertCPU(size int64) time.Duration {
	return 2*time.Minute + time.Duration(size/(16<<20))*time.Second
}

// convertQCOW2 writes the qcow2 disk to a scratch file, inspects it, and
// converts it into the image with qemu-img (Decision 9).
//
// The image is untrusted. A qcow2 can name a backing file or an external
// data file: a host path (the provider's keyring), a json: filename
// (another tenant's rbd image) or a URL (nbd, http, ssh), which qemu-img
// would read into the volume. So qemu-img info, which opens neither, must
// report none, and convert opens the image with "backing": null as a second
// guard. The scratch file is pinned to the file protocol.
//
// qemu-img convert never gets the provider's keyring: it runs as the
// attempt's own cephx user (importUser), whose caps cover the volume's image
// only, with a keyring and a conf of its own in the import's directory
// (0700, the files 0600). The user is revoked when the convert ends, and,
// before qemu-img is killed, when the import is cancelled: its sessions are
// blocklisted, so its watch on the image goes at once, and nothing else is.
func (r *Runtime) convertQCOW2(ctx context.Context, ioctx *rados.IOContext, id string, attempt int, disk io.Reader, virtualSize, size int64) error {
	dir, err := os.MkdirTemp(r.cfg.StateDir, "import-"+id+"-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	f, err := os.OpenFile(filepath.Join(dir, "disk.qcow2"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	limit := maxQCOW2Layer(size)
	n, err := io.Copy(f, io.LimitReader(disk, limit+1))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if n > limit {
		return tooLarge("the qcow2 layer is more than %d bytes, more than a %d-byte volume's disk and its metadata can need", limit, size)
	}
	src := qcow2Source(f.Name())
	got, err := r.inspectQCOW2(ctx, src)
	if err != nil {
		return err
	}
	if got > size {
		return tooLarge("the qcow2 disk is %d bytes, larger than the volume's %d", got, size)
	}
	if got != virtualSize {
		return invalidf("the qcow2 disk is %d bytes, its annotation says %d", got, virtualSize)
	}

	user := importUser(id, attempt)
	conf, err := r.importIdentity(ioctx, dir, id, user)
	if err != nil {
		return err
	}
	revoke := func() {
		if _, err := r.cluster.revokeEntity("client."+user, id, r.cfg.BlocklistDuration); err != nil {
			r.log.Error("revoking the import's user", "volume", id, "user", user, "error", err)
		}
	}
	defer revoke()
	target := strings.Join([]string{
		"driver=rbd",
		"pool=" + qemuOpt(r.cfg.Pool),
		"namespace=" + qemuOpt(id),
		"image=" + ImageName,
		"user=" + qemuOpt(user),
		"conf=" + qemuOpt(conf),
	}, ",")
	if _, err := r.qemuImg(ctx, convertCPU(size), convertAS, revoke, "convert", "-n", "--target-is-zero", src, "--target-image-opts", target); err != nil {
		// The disk passed inspection: a failure here is the provider's or
		// Ceph's, and the next attempt may succeed.
		return err
	}
	return nil
}

// importUser is the cephx user, without "client.", of import attempt
// attempt of volume id. It is no attachment's: those are "ecto-<id>".
func importUser(id string, attempt int) string {
	return fmt.Sprintf("ectoimport.%s.%d", id, attempt)
}

// importIdentity creates the import's user with an attachment's caps on
// the volume's fresh image, writes its keyring and a conf naming it into
// dir, and returns the conf. A user left by this attempt number with
// other caps (a crashed provider's, before the image was recreated) is
// revoked and made anew.
func (r *Runtime) importIdentity(ioctx *rados.IOContext, dir, id, user string) (string, error) {
	imageID, err := imageID(ioctx)
	if err != nil {
		return "", err
	}
	entity := "client." + user
	key, err := r.cluster.ensureEntity(entity, id, imageID, false)
	if errors.Is(err, errCapsConflict) {
		if _, err = r.cluster.revokeEntity(entity, id, r.cfg.BlocklistDuration); err == nil {
			key, err = r.cluster.ensureEntity(entity, id, imageID, false)
		}
	}
	if err != nil {
		return "", fmt.Errorf("creating the import's user: %w", err)
	}
	keyring, conf := filepath.Join(dir, "keyring"), filepath.Join(dir, "ceph.conf")
	if err := os.WriteFile(keyring, fmt.Appendf(nil, "[%s]\n\tkey = %s\n", entity, key), 0o600); err != nil {
		return "", err
	}
	// The user may not blocklist (rbdconn.Caps), so its librbd must not try
	// to when it breaks a lock.
	body := fmt.Sprintf("[global]\nfsid = %s\nmon_host = %s\nauth_client_required = cephx\nkeyring = %s\nrbd_blocklist_on_break_lock = false\n",
		r.cluster.fsid, r.cluster.monHost, keyring)
	if err := os.WriteFile(conf, []byte(body), 0o600); err != nil {
		return "", err
	}
	return conf, nil
}

// qcow2Source is the json: filename qemu-img opens a scratch qcow2 with:
// the file protocol, and no backing file whatever the image names. (In
// --image-opts' dotted syntax, backing=null names a node called "null";
// only JSON has the null.)
func qcow2Source(path string) string {
	b, _ := json.Marshal(map[string]any{
		"driver":  "qcow2",
		"file":    map[string]any{"driver": "file", "filename": path},
		"backing": nil,
	})
	return "json:" + string(b)
}

// qemuOpt escapes a qemu option value: a comma is doubled.
func qemuOpt(v string) string { return strings.ReplaceAll(v, ",", ",,") }

// qcow2Info is what qemu-img info --output=json reports that an import
// checks.
type qcow2Info struct {
	Format              string `json:"format"`
	VirtualSize         int64  `json:"virtual-size"`
	Encrypted           bool   `json:"encrypted"`
	BackingFilename     string `json:"backing-filename"`
	FullBackingFilename string `json:"full-backing-filename"`
	BackingFormat       string `json:"backing-filename-format"`
	FormatSpecific      struct {
		Data map[string]json.RawMessage `json:"data"`
	} `json:"format-specific"`
}

// inspectQCOW2 asks qemu-img for the qcow2's virtual size, and refuses a
// disk that is not a self-contained qcow2: one with a backing file, an
// external data file, encryption, marked corrupt, or with metadata that
// qemu-img check finds corrupt.
func (r *Runtime) inspectQCOW2(ctx context.Context, src string) (int64, error) {
	out, err := r.qemuImg(ctx, inspectCPU, inspectAS, nil, "info", "--output=json", src)
	if err != nil {
		return 0, inspectErr(err)
	}
	var info qcow2Info
	if err := json.Unmarshal(out, &info); err != nil {
		return 0, invalidf("qemu-img info: %w", err)
	}
	data := info.FormatSpecific.Data
	_, dataFile := data["data-file"]
	_, dataFileRaw := data["data-file-raw"]
	switch {
	case info.Format != "qcow2":
		return 0, invalidf("the disk is %q, not qcow2", info.Format)
	case info.BackingFilename != "" || info.FullBackingFilename != "" || info.BackingFormat != "":
		return 0, invalid(errors.New("the qcow2 disk has a backing file; a disk artifact must be self-contained"))
	case dataFile || dataFileRaw:
		return 0, invalid(errors.New("the qcow2 disk has an external data file; a disk artifact must be self-contained"))
	case info.Encrypted:
		return 0, invalid(errors.New("the qcow2 disk is encrypted"))
	case string(data["corrupt"]) == "true":
		return 0, invalid(errors.New("the qcow2 disk is marked corrupt"))
	case info.VirtualSize <= 0:
		return 0, invalidf("the qcow2 disk has virtual size %d", info.VirtualSize)
	}
	// check reads all the metadata: a disk whose tables point past its end
	// or overlap would otherwise convert, silently, to zeros. Exit status 3
	// is leaked clusters only, which is harmless.
	if _, err := r.qemuImg(ctx, inspectCPU, inspectAS, nil, "check", "--output=json", src); err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 3 {
			return 0, inspectErr(err)
		}
	}
	return info.VirtualSize, nil
}

// qemuImg runs qemu-img with args under prlimit with the CPU-time and
// address-space limits, without core dumps, and with the minimal
// environment. It returns qemu-img's output. An error is a *cannotRunError
// when qemu-img (or prlimit) could not be started at all, any other when it
// ran and failed. When ctx ends, qemu-img is killed, after onCancel, if set.
func (r *Runtime) qemuImg(ctx context.Context, cpu time.Duration, as int64, onCancel func(), args ...string) ([]byte, error) {
	cmd := qemuImgCmd(ctx, r.cfg.Prlimit, r.cfg.QemuImg, cpu, as, args...)
	if onCancel != nil {
		cmd.Cancel = func() error {
			onCancel()
			return cmd.Process.Kill()
		}
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	wait, err := startPinned(cmd)
	if err == nil {
		err = wait()
	}
	out := stdout.Bytes()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return out, nil
	case !errors.As(err, &exit):
		return nil, &cannotRunError{fmt.Errorf("running qemu-img %s: %w", args[0], err)}
	case exit.ExitCode() == 126 || exit.ExitCode() == 127:
		// prlimit could not exec qemu-img.
		return nil, &cannotRunError{fmt.Errorf("running qemu-img %s: %w: %s", args[0], err, firstLine(stderr.Bytes()))}
	default:
		return nil, fmt.Errorf("qemu-img %s: %w: %s", args[0], err, firstLine(stderr.Bytes()))
	}
}

// cannotRunError: qemu-img could not be started, e.g. a missing binary.
// It is the provider's problem, not the source's.
type cannotRunError struct{ err error }

func (e *cannotRunError) Error() string { return e.err.Error() }
func (e *cannotRunError) Unwrap() error { return e.err }

// inspectErr classifies a failed inspection: SOURCE_INVALID, unless
// qemu-img could not run.
func inspectErr(err error) error {
	var cr *cannotRunError
	if errors.As(err, &cr) {
		return err
	}
	return invalid(err)
}

// firstLine is the first line of qemu-img's stderr, at most 512 bytes: it
// goes into the volume's message.
func firstLine(b []byte) string {
	b = bytes.TrimSpace(b)
	if i := bytes.IndexByte(b, '\n'); i >= 0 {
		b = b[:i]
	}
	if len(b) > 512 {
		b = b[:512]
	}
	return string(b)
}

// maxQCOW2Layer bounds the qcow2 layer of a volume of size bytes. A qcow2
// holds at most the disk's data plus its metadata. The metadata is at most
// an L2 entry (16 bytes with extended L2) and a refcount entry (up to 8
// bytes) per cluster, that is 24 bytes per cluster: with the smallest
// cluster, 512 bytes, under size/21. Allowed: size + size/16 + 64 MiB, the
// constant covering the header, the L1 and refcount tables, and small
// images. A layer beyond it is SOURCE_TOO_LARGE.
func maxQCOW2Layer(size int64) int64 { return size + size/16 + 64<<20 }

// fill reads from r until buf is full or r ends. Unlike io.ReadFull, it
// returns io.EOF only for r's own clean end, never for r's errors.
func fill(r io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// importBackoff is how long after its failed-th failed attempt a volume's
// next import attempt may start: base, doubled per failed attempt, at most
// 32 times base.
func importBackoff(base time.Duration, failed int) time.Duration {
	return base << min(max(failed-1, 0), 5)
}

// maxLayerSize bounds the layer of a volume of size bytes, compressed or
// not: a qcow2 of it at its largest (maxQCOW2Layer), plus 1/64 for the
// framing of incompressible data (gzip and zstd add far less). A raw disk
// is at most size bytes.
func maxLayerSize(size int64) int64 { return maxQCOW2Layer(size) + maxQCOW2Layer(size)/64 }

// publicError is what a volume's message says of an import's failure. The
// tenant names the source, and may name any URL, an internal service's
// too: so of a source that could not be pulled, or of a network failure,
// the message says what went wrong, never what the other end answered (its
// status, headers, body, content type or sizes), which would make the
// provider an oracle of what it can reach. The log has the details. Of an
// ectobase disk artifact that is no acceptable disk, and of the provider's
// own failures, it says all.
func publicError(err error) string {
	var se *sourceError
	var er *errcode.ErrorResponse
	switch {
	case errors.Is(err, ocidisk.ErrNotAllowed), errors.Is(err, ocidisk.ErrStalled), errors.Is(err, ocidisk.ErrTooSlow):
		return err.Error()
	case errors.Is(err, ocidisk.ErrTransport):
		return "the registry could not be reached, or the download was cut off"
	case !errors.As(err, &se) || se.reason != "":
		return err.Error()
	case errors.Is(err, ocidisk.ErrNotDisk):
		return "it is not an ectobase disk artifact"
	case errors.Is(err, errdef.ErrNotFound):
		return "the registry has no such artifact"
	case errors.As(err, &er) && (er.StatusCode == http.StatusUnauthorized || er.StatusCode == http.StatusForbidden):
		return "the registry refused access"
	default:
		return "it could not be pulled"
	}
}

// qemuImgCmd is the command that runs qemuImg with args under prlimit with
// the CPU-time and address-space limits, without core dumps, with the
// minimal environment, killed when ctx ends, and when the provider dies
// (SIGKILL as its parent-death signal, which survives prlimit's exec;
// start it with startPinned): an orphan would go on parsing an untrusted
// image, with the volume open.
func qemuImgCmd(ctx context.Context, prlimit, qemuImg string, cpu time.Duration, as int64, args ...string) *exec.Cmd {
	argv := append([]string{
		fmt.Sprintf("--cpu=%d", int64(cpu/time.Second)),
		fmt.Sprintf("--as=%d", as),
		"--core=0",
		"--", qemuImg,
	}, args...)
	cmd := exec.CommandContext(ctx, prlimit, argv...)
	cmd.Env = childEnv()
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	return cmd
}

// startPinned starts cmd from a goroutine locked to its OS thread, and
// keeps it locked until cmd exits; wait returns cmd.Wait's error. The
// parent-death signal (Pdeathsig) fires when the thread that forked the
// child exits, not the process: Go ends a thread whenever a goroutine
// exits while locked to it, so a child forked on a thread any goroutine
// may get would die at random. The pinned thread exits only with the
// process.
func startPinned(cmd *exec.Cmd) (wait func() error, err error) {
	started, done := make(chan error, 1), make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		started <- nil
		done <- cmd.Wait()
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return func() error { return <-done }, nil
}
