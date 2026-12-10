// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
)

// The objects of an RBD image v2, and of an RBD namespace, a purge knows by
// name.
const (
	headerPrefix    = "rbd_header."
	objectMapPrefix = "rbd_object_map."
	// snapKeyPrefix names a snapshot in its image's header's omap:
	// snapKeyPrefix + the snapshot id, 16 hex digits.
	snapKeyPrefix = "snapshot_"
	// rbdDirectory marks the RBD namespace as existing (librbd's
	// namespace_exists asserts it): a purge empties it last.
	rbdDirectory = "rbd_directory"
)

const (
	// purgeWorkers is how many object removals a purge runs at once.
	purgeWorkers = 32
	// snapBatch is how many snapshot ids one step removes at once.
	snapBatch = 256
	// purgeCheckEvery is how many objects a purge removes between checks
	// that its volume is still being deleted.
	purgeCheckEvery = 512
)

// purge empties namespace ns, without librbd: librbd removes an image by
// visiting every object its size allows (a tenant can disable the object
// map and grow its image to 10 TiB: millions of round trips), and a
// snapshot in about a second, each waiting for an OSD map. Instead it
// lists the namespace's objects and removes each; then, per image header,
// it removes the header's snapshots (removeSnapshots) and the header; it
// empties the RBD directory last, and leaves it: the namespace exists until
// removeNamespace. A
// header goes only once its snapshots are gone, so a purge cut short finds
// them again. The OSDs trim the snapshots' clones in the background; until
// they did, a removed object with clones may still be listed.
//
// It stops when ctx ends, or when still reports false (checked now and
// then: another call finished the delete, and a new volume may live in
// the namespace), and reports whether the namespace is empty: a purge cut
// short is resumed by the next one. The caller has revoked every key that
// reached the namespace, so nothing is added to it meanwhile.
func (c *cluster) purge(ctx context.Context, ns string, still func() (bool, error), log *slog.Logger) (bool, error) {
	if ok, err := still(); err != nil || !ok {
		return false, err
	}
	io, err := c.ioctx(ns)
	if err != nil {
		return false, err
	}
	defer io.Destroy()
	ioctx := io.IOContext
	it, err := ioctx.Iter()
	if err != nil {
		return false, fmt.Errorf("listing the namespace's objects: %w", err)
	}
	defer it.Close()

	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	work := make(chan string)
	for range purgeWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for oid := range work {
				if err := ioctx.Delete(oid); err != nil && !errors.Is(err, rados.ErrNotFound) {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("removing object %s: %w", oid, err)
					}
					mu.Unlock()
				}
			}
		}()
	}
	failed := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return firstErr != nil
	}
	var headers []string
	complete, n := true, 0
	for it.Next() {
		if ctx.Err() != nil || failed() {
			complete = false
			break
		}
		oid := it.Value()
		if strings.HasPrefix(oid, headerPrefix) {
			headers = append(headers, oid)
			continue
		}
		if oid == rbdDirectory {
			continue
		}
		work <- oid
		if n++; n%purgeCheckEvery == 0 {
			ok, err := still()
			if err != nil || !ok {
				complete = false
				mu.Lock()
				firstErr = cmp.Or(firstErr, err)
				mu.Unlock()
				break
			}
		}
	}
	close(work)
	wg.Wait()
	if firstErr != nil {
		return false, firstErr
	}
	if err := it.Err(); err != nil {
		return false, fmt.Errorf("listing the namespace's objects: %w", err)
	}
	if !complete {
		return false, nil
	}
	for _, h := range headers {
		_, done, err := c.removeSnapshots(ctx, ns, strings.TrimPrefix(h, headerPrefix), log)
		if err != nil || !done {
			return false, err
		}
		if err := ioctx.Delete(h); err != nil && !errors.Is(err, rados.ErrNotFound) {
			return false, fmt.Errorf("removing object %s: %w", h, err)
		}
	}
	// Emptied of its images, not removed: the namespace exists, and its
	// record can be dropped, until removeNamespace.
	if err := clearDirectory(ioctx); err != nil {
		return false, err
	}
	return true, nil
}

// clearDirectory removes every image's entries (name_<name>, id_<id>) from
// the RBD directory of ioctx's namespace, and keeps its others (its state:
// librbd's namespace_exists asserts it).
func clearDirectory(ioctx *rados.IOContext) error {
	for _, prefix := range []string{"name_", "id_"} {
		for {
			vals, err := ioctx.GetOmapValues(rbdDirectory, "", prefix, 1024)
			if errors.Is(err, rados.ErrNotFound) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("listing %s: %w", rbdDirectory, err)
			}
			if len(vals) == 0 {
				break
			}
			keys := make([]string, 0, len(vals))
			for k := range vals {
				keys = append(keys, k)
			}
			if err := ioctx.RmOmapKeys(rbdDirectory, keys); err != nil {
				return fmt.Errorf("emptying %s: %w", rbdDirectory, err)
			}
		}
	}
	return nil
}

// removeSnapshots removes every snapshot of the image imageID in
// namespace ns, without librbd, a batch at a time until ctx ends: it
// removes the batch's ids from the pool all at once (removeSnapIDs), then
// their entries in the header and their object maps. It returns how many
// it removed, and whether none is left.
//
// A batch takes the monitors one OSD map or a few, a second or more; a
// batch ctx abandons goes on in the background (snapStep), and the next
// call finds what it did not finish.
//
// The header is the tenant's to write: an id there need not be a
// snapshot of this image. An id the pool refuses to remove is logged and
// its entry dropped all the same, so that no header can stop a purge. An
// id of another image's snapshot (snapshot ids are pool-wide) is removed
// with it: ectobase makes no snapshots, and keeps none a tenant makes
// (spec §10).
func (c *cluster) removeSnapshots(ctx context.Context, ns, imageID string, log *slog.Logger) (removed int, done bool, err error) {
	io, err := c.ioctx(ns)
	if err != nil {
		return 0, false, err
	}
	defer io.Destroy()
	header := headerPrefix + imageID
	for {
		if ctx.Err() != nil {
			return removed, false, nil
		}
		vals, err := io.GetOmapValues(header, "", snapKeyPrefix, snapBatch)
		if errors.Is(err, rados.ErrNotFound) {
			return removed, true, nil
		}
		if err != nil {
			return removed, false, fmt.Errorf("listing the snapshots of image %s: %w", imageID, err)
		}
		if len(vals) == 0 {
			return removed, true, nil
		}
		keys := make([]string, 0, len(vals))
		for k := range vals {
			keys = append(keys, k)
		}
		res := make(chan error, 1)
		if err := c.background(ns, func(io *rados.IOContext) { res <- snapStep(io, imageID, keys, log) }); err != nil {
			return removed, false, err
		}
		select {
		case err := <-res:
			if err != nil {
				return removed, false, err
			}
			removed += len(keys)
		case <-ctx.Done():
			return removed, false, nil
		}
	}
}

// snapStep removes the snapshots of image imageID in ioctx's namespace
// whose header entries are keys: their ids from the pool, at once, then the
// entries and the snapshots' object maps.
func snapStep(ioctx *rados.IOContext, imageID string, keys []string, log *slog.Logger) error {
	var ids []uint64
	for _, k := range keys {
		if id, err := strconv.ParseUint(strings.TrimPrefix(k, snapKeyPrefix), 16, 64); err == nil {
			ids = append(ids, id)
		}
	}
	for i, ret := range removeSnapIDs(ioctx, ids) {
		switch {
		case ret == 0, ret == -int(syscall.ENOENT):
		case ret == -int(syscall.ESHUTDOWN):
			return fmt.Errorf("removing snapshot id %d: %w", ids[i], errnoError(ret))
		default:
			log.Warn("the pool refused to remove a snapshot id an image's header names", "image", imageID, "snapshot", ids[i], "errno", -ret)
		}
	}
	header := headerPrefix + imageID
	if err := ioctx.RmOmapKeys(header, keys); err != nil && !errors.Is(err, rados.ErrNotFound) {
		return fmt.Errorf("dropping the snapshots from image %s's header: %w", imageID, err)
	}
	for _, id := range ids {
		if err := ioctx.Delete(snapObjectMap(imageID, id)); err != nil && !errors.Is(err, rados.ErrNotFound) {
			return fmt.Errorf("removing a snapshot's object map: %w", err)
		}
	}
	return nil
}

// snapObjectMap is the object map of snapshot id of image imageID.
func snapObjectMap(imageID string, id uint64) string {
	return fmt.Sprintf("%s%s.%016x", objectMapPrefix, imageID, id)
}

// setSize sets the size of the image imageID in ioctx's namespace in its
// header (cls_rbd's set_size), without librbd's resize: shrinking an image
// visits every object between the sizes, and its object map, which would
// spare that, is the tenant's to disable or forge. Objects past the new end
// stay until the volume is deleted.
func setSize(ioctx *rados.IOContext, imageID string, size int64) error {
	op := rados.CreateWriteOp()
	defer op.Release()
	op.Exec("rbd", "set_size", binary.LittleEndian.AppendUint64(nil, uint64(size)))
	if err := op.Operate(ioctx, headerPrefix+imageID, rados.OperationNoFlag); err != nil {
		return fmt.Errorf("setting the image's size: %w", err)
	}
	return nil
}

// checkImage returns the RBD image id of volume id's image in ioctx's
// namespace, and logs a size or features other than its record's: a holder
// changed them (its header is the holder's to write; spec §10). Neither is
// corrected: a smaller size would be the holder's to undo; a larger one,
// or the object map disabled, can stall a librbd shrink or removal, which
// the provider no longer does (purge, setSize); re-enabling the object map
// would rebuild it, visiting every object the size allows.
func (r *Runtime) checkImage(ioctx *rados.IOContext, id string, rec *record) (string, error) {
	img, err := rbd.OpenImageReadOnly(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		return "", fmt.Errorf("opening the image: %w", err)
	}
	defer func() { _ = img.Close() }()
	imageID, err := img.GetId()
	if err != nil {
		return "", fmt.Errorf("reading the image's id: %w", err)
	}
	size, err := img.GetSize()
	if err != nil {
		return "", fmt.Errorf("reading the image's size: %w", err)
	}
	features, err := img.GetFeatures()
	if err != nil {
		return "", fmt.Errorf("reading the image's features: %w", err)
	}
	if int64(size) != rec.Size || features != imageFeatures {
		r.log.Warn("the image differs from its record: a holder changed it", "volume", id,
			"size", size, "recordSize", rec.Size, "features", fmt.Sprintf("%#x", features), "wantFeatures", fmt.Sprintf("%#x", uint64(imageFeatures)))
	}
	return imageID, nil
}
