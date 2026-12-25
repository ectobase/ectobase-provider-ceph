// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/ocidisk"
	"github.com/ectobase/ectobase/pkg/ocidisk/qcow2"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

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
			if _, err := r.cluster.revokeImport(importUser(id, rec.ImportAttempts), id); err != nil {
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
	var se *ocidisk.SourceError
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
			rec.Phase, rec.Message, rec.Reason = phaseFailed, fmt.Sprintf("importing %s: %s", reference, ocidisk.PublicError(ierr)), se.Reason
		default:
			// The provider's side failed, or the network: transient, but
			// counted, so that a source that only ever fails this way still
			// ends.
			rec.FailedAttempts++
			if rec.FailedAttempts >= r.cfg.MaxImportAttempts {
				final = true
				rec.Phase, rec.Reason = phaseFailed, ""
				rec.Message = fmt.Sprintf("importing %s failed %d attempts; the last: %s", reference, rec.FailedAttempts, ocidisk.PublicError(ierr))
				break
			}
			retry := time.Now().Add(importBackoff(r.cfg.ImportRetryBackoff, rec.FailedAttempts)).UTC().Truncate(time.Second)
			rec.RetryAfter = &retry
			rec.Message = fmt.Sprintf("import attempt %d of %s failed: %s; the next CreateVolume retries it, from %s", attempt, reference, ocidisk.PublicError(ierr), retry.Format(time.RFC3339))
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
		return ocidisk.SourceFailure(err)
	}
	if digest == "" {
		if err := r.pinResolved(ctx, id, c.attempt, art.Resolved.Digest.String()); err != nil {
			return err
		}
	}
	if art.VirtualSize > size {
		return ocidisk.TooLarge("the disk is %d bytes, larger than the volume's %d", art.VirtualSize, size)
	}
	// The download reads the layer up to its descriptor's size, and no
	// further; but that size is the tenant's, and bytes that decompress to
	// nothing (zstd skippable frames, empty gzip members) never idle.
	if limit := ocidisk.MaxLayer(size); art.Layer.Size > limit {
		return ocidisk.TooLarge("the layer is more than %d bytes, more than a %d-byte volume's disk can take", limit, size)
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
		return ocidisk.SourceFailure(err)
	}
	defer func() { _ = disk.Close() }()
	switch art.Format {
	case ocidisk.FormatQCOW2:
		return r.convertQCOW2(ctx, ioctx.IOContext, id, c.attempt, ocidisk.SourceReader(disk), art.VirtualSize, size)
	default:
		return writeRaw(ioctx.IOContext, ocidisk.SourceReader(disk), art.VirtualSize)
	}
}

// writeRaw writes a raw disk into the fresh image.
func writeRaw(ioctx *rados.IOContext, disk io.Reader, virtualSize int64) error {
	img, err := rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		return fmt.Errorf("opening the image: %w", err)
	}
	defer func() { _ = img.Close() }()
	if err := ocidisk.WriteRaw(img, disk, virtualSize); err != nil {
		return err
	}
	if err := img.Flush(); err != nil {
		return fmt.Errorf("flushing the image: %w", err)
	}
	return nil
}

// convertQCOW2 writes the qcow2 disk to a scratch file, inspects it, and
// converts it into the image with qemu-img (Decision 9): package qcow2 of
// core, which guards against an untrusted image.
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
	d, err := qcow2.Tools{QemuImg: r.cfg.QemuImg, Prlimit: r.cfg.Prlimit}.Open(ctx, disk, dir, virtualSize, size)
	if err != nil {
		return err
	}

	user := importUser(id, attempt)
	conf, err := r.importIdentity(ioctx, dir, id, user)
	if err != nil {
		return err
	}
	revoke := func() {
		if _, err := r.cluster.revokeImport(user, id); err != nil {
			r.log.Error("revoking the import's user", "volume", id, "user", user, "error", err)
		}
	}
	defer revoke()
	target := strings.Join([]string{
		"driver=rbd",
		"pool=" + qcow2.Option(r.cfg.Pool),
		"namespace=" + qcow2.Option(id),
		"image=" + ImageName,
		"user=" + qcow2.Option(user),
		"conf=" + qcow2.Option(conf),
	}, ",")
	return d.Convert(ctx, qcow2.Target{Options: target, OnCancel: revoke})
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
	key, err := r.cluster.ensureEntity(entity, id, imageID, rbdconn.Scope{}, false, "")
	if errors.Is(err, errCapsConflict) {
		if _, err = r.cluster.revokeImport(user, id); err == nil {
			key, err = r.cluster.ensureEntity(entity, id, imageID, rbdconn.Scope{}, false, "")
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

// importBackoff is how long after its failed-th failed attempt a volume's
// next import attempt may start: base, doubled per failed attempt, at most
// 32 times base.
func importBackoff(base time.Duration, failed int) time.Duration {
	return base << min(max(failed-1, 0), 5)
}
