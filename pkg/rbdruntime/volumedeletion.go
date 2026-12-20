// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
)

// Retiring a volume's integrity restriction on verified deletion. A
// restricted volume (volumeintegrity.go) whose RBD image is deleted
// permanently holds no data a fenced client could have written: its
// restriction is retired, with the disposition Deleted (not Resolved),
// and the evidence: the image ids, when, and the backend check made. Only
// the restriction is retired: the incident, its fence part (open until
// acknowledged) and every fence obligation stay as they are.
//
// Permanent, for the provider's RBD images: the provider never moves an
// image to the RBD trash; DeleteVolume purges every object of the volume's
// namespace (purge.go) and removes the RBD namespace. An image is
// permanently gone when, in the volume's RADOS namespace of the pool:
//   - no object of it is listed: no rbd_header.<id>, rbd_object_map.<id>*
//     nor rbd_data.<id>.* (a snapshot's clones not yet trimmed keep its
//     data objects listed: not gone yet);
//   - the RBD trash of the namespace holds no entry of it.
//
// While the volume has no record (deleted, and not made again), the check
// covers every image: no rbd_header., rbd_id., rbd_object_map. nor
// rbd_data. object at all, and an empty trash. Once a volume of the same id
// was made again, only the image ids recorded at its deletion are checked,
// and none recorded is no proof. A failed or partial delete, an image left
// in the trash, a listing or trash read that fails: not verified, and the
// restriction stays. Never on an assumption.
//
// Crash safety. DeleteVolume records the deletion (volumeDeletion: pool,
// volume, image ids) in the fence record before it purges, whenever an
// incident restricts the volume. The retirement is attempted when the
// delete finishes, by every DeleteVolume of the volume (a retry, a
// repeat), and by every audit (a crash in between, a delete whose OSDs
// still trim clones): each under the volume record's lock, then the fence
// record's (the order Publish takes them), so no CreateVolume, Publish nor
// incident interleaves. A recorded deletion binds the volume id to the
// pool: an id unknown to the pool is never retired.
//
// Which incidents a deletion retires: while the volume has no record,
// every incident that restricts the volume in this pool (its image is
// gone, and no image exists to inherit the restriction); once a volume of
// the same id exists again, only those opened before the deletion was last
// recorded (incidentRecord.N ≤ volumeDeletion.UpTo): one opened later
// stays, it may concern the new image. A verified deletion stays as a
// tombstone while the volume has no record, so an incident opened later
// about it is retired too; it goes once the id is used again.

// volumeDeletion is a deletion of a restricted volume, recorded before its
// purge.
type volumeDeletion struct {
	ID     string `json:"id"`
	Pool   string `json:"pool"`
	Volume string `json:"volume"`
	// ImageIDs are the RBD image ids the volume had when deleted.
	ImageIDs []string  `json:"imageIDs,omitempty"`
	Since    time.Time `json:"since"`
	// UpTo is the record's IncidentSeq when it was last recorded.
	UpTo uint64 `json:"upTo"`
	// Verified is when the images were last verified gone, Check how.
	Verified *time.Time `json:"verified,omitempty"`
	Check    string     `json:"check,omitempty"`
}

// retirement is an incident's disposition Deleted of one volume.
type retirement struct {
	At       time.Time `json:"at"`
	Deletion string    `json:"deletion"`
	ImageIDs []string  `json:"imageIDs,omitempty"`
	Check    string    `json:"check"`
}

// VolumeDeletion is a volume's restriction retired as Deleted.
type VolumeDeletion struct {
	Volume   string
	Incident string
	At       time.Time
	// Deletion is the recorded deletion's id; ImageIDs its images; Check
	// the backend check that verified them gone.
	Deletion string
	ImageIDs []string
	Check    string
}

// deletionHistory bounds the verified deletions the record keeps.
const deletionHistory = 100

// deletionOf returns the deletion recorded of volume of pool, or nil.
func (o *obligations) deletionOf(pool, volume string) *volumeDeletion {
	i := slices.IndexFunc(o.Deletions, func(d *volumeDeletion) bool { return d.Pool == pool && d.Volume == volume })
	if i < 0 {
		return nil
	}
	return o.Deletions[i]
}

// implicatesIn reports whether the incident implicates volume as a volume
// of pool: named with one of its obligations' pools being pool (or any
// pool), or found by pool's enumeration.
func (in *incidentRecord) implicatesIn(pool, volume string) bool {
	if volume != "" && slices.Contains(in.Volumes, volume) && (slices.Contains(in.Pools, pool) || slices.Contains(in.Pools, anyPool)) {
		return true
	}
	return in.allVolumes() && slices.Contains(in.Enumerated[pool], volume)
}

// restrictsIn is restricts, for volume as a volume of pool.
func (in *incidentRecord) restrictsIn(pool, volume string) bool {
	return in.Resolutions[volume] == nil && in.Retired[volume] == nil && in.implicatesIn(pool, volume)
}

// noteDeletion records, or extends, the deletion of volume of pool with
// image id imageID ("" when it has none), when an incident restricts it.
// It reports whether it changed o.
func (o *obligations) noteDeletion(pool, volume, imageID string, now time.Time) bool {
	if !slices.ContainsFunc(o.Incidents, func(in *incidentRecord) bool { return in.restrictsIn(pool, volume) }) {
		return false
	}
	d := o.deletionOf(pool, volume)
	if d == nil {
		d = &volumeDeletion{ID: newRecordID("deletion-", o.IncidentSeq), Pool: pool, Volume: volume, Since: now}
		o.Deletions = append(o.Deletions, d)
	} else if d.UpTo == o.IncidentSeq && (imageID == "" || slices.Contains(d.ImageIDs, imageID)) {
		return false
	}
	if imageID != "" && !slices.Contains(d.ImageIDs, imageID) {
		d.ImageIDs = append(d.ImageIDs, imageID)
	}
	d.UpTo = o.IncidentSeq
	return true
}

// retire retires, as Deleted, the restriction of d's volume in every
// incident d covers (above), once check verified its images gone; exists
// says whether a volume of the same id has a record now. It returns the
// incidents it retired, and drops d when the id is used again. It touches
// nothing else: no incident's fence part, no obligation.
func (o *obligations) retire(d *volumeDeletion, exists bool, check string, now time.Time) []string {
	var ids []string
	for _, in := range o.Incidents {
		if !in.restrictsIn(d.Pool, d.Volume) || (exists && in.N > d.UpTo) {
			continue
		}
		if in.Retired == nil {
			in.Retired = map[string]*retirement{}
		}
		in.Retired[d.Volume] = &retirement{At: now, Deletion: d.ID, ImageIDs: slices.Clone(d.ImageIDs), Check: check}
		ids = append(ids, in.ID)
	}
	d.Verified, d.Check = &now, check
	if exists {
		o.Deletions = slices.DeleteFunc(o.Deletions, func(x *volumeDeletion) bool { return x == d })
	}
	o.trimDeletions()
	o.trimIncidents()
	return ids
}

// trimDeletions keeps every deletion not verified and the last
// deletionHistory verified ones.
func (o *obligations) trimDeletions() {
	verified := 0
	for _, d := range o.Deletions {
		if d.Verified != nil {
			verified++
		}
	}
	drop := verified - deletionHistory
	o.Deletions = slices.DeleteFunc(o.Deletions, func(d *volumeDeletion) bool {
		if d.Verified != nil && drop > 0 {
			drop--
			return true
		}
		return false
	})
}

// imageGone says whether the listing of a volume's RADOS namespace
// (objects) and its RBD trash (trash ids) show the images permanently
// gone: every image when all, else those of imageIDs (none is no proof).
// It returns what it checked, or why they are not gone.
func imageGone(objects, trash, imageIDs []string, all bool) (bool, string) {
	if !all && len(imageIDs) == 0 {
		return false, "no image id was recorded at the deletion, and a volume of the same id exists: nothing to verify"
	}
	var left []string
	for _, oid := range objects {
		if all {
			for _, p := range []string{headerPrefix, "rbd_id.", objectMapPrefix, "rbd_data."} {
				if strings.HasPrefix(oid, p) {
					left = append(left, oid)
				}
			}
			continue
		}
		for _, id := range imageIDs {
			if oid == headerPrefix+id || strings.HasPrefix(oid, objectMapPrefix+id) || strings.HasPrefix(oid, "rbd_data."+id+".") {
				left = append(left, oid)
			}
		}
	}
	var inTrash []string
	for _, id := range trash {
		if all || slices.Contains(imageIDs, id) {
			inTrash = append(inTrash, id)
		}
	}
	if len(left) > 0 || len(inTrash) > 0 {
		return false, fmt.Sprintf("not gone: %d object(s) of the image(s) listed (%s), trash entries %v", len(left), strings.Join(left[:min(len(left), 3)], ", "), inTrash)
	}
	what := "image(s) " + strings.Join(imageIDs, ", ")
	if all {
		what = "every image (no rbd_header., rbd_id., rbd_object_map. nor rbd_data. object)"
	}
	return true, fmt.Sprintf("rados ls of the namespace (%d objects) lists no object of %s; the RBD trash holds no entry of them", len(objects), what)
}

// verifyGone lists volume's RADOS namespace and RBD trash, and checks with
// imageGone.
func (r *Runtime) verifyGone(volume string, imageIDs []string, all bool) (bool, string, error) {
	io, err := r.cluster.ioctx(volume)
	if err != nil {
		return false, "", err
	}
	defer io.Destroy()
	var objects []string
	hasTrash := false
	if err := io.ListObjects(func(oid string) {
		objects = append(objects, oid)
		hasTrash = hasTrash || oid == "rbd_trash"
	}); err != nil {
		return false, "", fmt.Errorf("listing namespace %s: %w", volume, err)
	}
	var trash []string
	if hasTrash {
		infos, err := rbd.GetTrashList(io.IOContext)
		if err != nil {
			return false, "", fmt.Errorf("listing the RBD trash of namespace %s: %w", volume, err)
		}
		for _, i := range infos {
			trash = append(trash, i.Id)
		}
	}
	ok, check := imageGone(objects, trash, imageIDs, all)
	return ok, fmt.Sprintf("pool %s namespace %s: %s", r.cfg.Pool, volume, check), nil
}

// noteDeletion records the deletion of volume, with its image's id, in the
// fence record when an incident restricts it (DeleteVolume, under the
// volume's lock, before the purge). A fence record it cannot reach (lost,
// unreadable) records nothing and fails nothing: the restriction then
// stays until resolved, and cleanup stays available.
func (r *Runtime) noteDeletion(ctx context.Context, l *locked, volume string) {
	id, err := imageID(l.ioctx)
	if errors.Is(err, rbd.ErrNotFound) || errors.Is(err, rados.ErrNotFound) {
		id, err = "", nil
	}
	if err != nil {
		r.log.Warn("the deletion of a volume is not recorded for its integrity restriction: it stays until resolved", "volume", volume, "error", err)
		return
	}
	err = r.store.withObligations(ctx, func(tx *obligationTx) error {
		if !tx.o.noteDeletion(r.cfg.Pool, volume, id, time.Now().UTC()) {
			return nil
		}
		return tx.save()
	})
	if err != nil {
		r.log.Warn("the deletion of a volume is not recorded for its integrity restriction: it stays until resolved", "volume", volume, "error", err)
	}
}

// retireDeleted retires volume's integrity restrictions if its deletion is
// recorded and verified now (above), under the volume record's lock, then
// the fence record's. It returns the incidents retired.
func (r *Runtime) retireDeleted(ctx context.Context, volume string) ([]string, error) {
	var retired []string
	var check string
	err := r.store.withRecordLock(ctx, volume, func(l *locked) error {
		if l.rec == nil {
			// The lock made an empty record object: leave none.
			defer func() { _ = l.drop() }()
		}
		// A DELETING record is the deleted volume's, not a new one's.
		exists := l.rec != nil && l.rec.Phase != phaseDeleting
		return r.store.withObligations(ctx, func(tx *obligationTx) error {
			d := tx.o.deletionOf(r.cfg.Pool, volume)
			if d == nil {
				return nil
			}
			if exists && d.Verified != nil {
				// Verified, and the id used again: every incident it
				// covered is retired, a later one may concern the new
				// image.
				tx.o.Deletions = slices.DeleteFunc(tx.o.Deletions, func(x *volumeDeletion) bool { return x == d })
				return tx.save()
			}
			ok, c, err := r.verifyGone(volume, d.ImageIDs, !exists)
			if err != nil {
				return err
			}
			if r.beforeRetire != nil {
				if ok, c, err = r.beforeRetire(ok, c); err != nil {
					return err
				}
			}
			if !ok {
				check = c
				return nil
			}
			retired = tx.o.retire(d, exists, c, time.Now().UTC())
			return tx.save()
		})
	})
	if err != nil {
		return nil, err
	}
	if len(retired) > 0 {
		r.log.Warn("volume integrity restrictions retired: the volume's image is verified permanently deleted", "volume", volume, "incidents", retired)
	} else if check != "" {
		r.log.Info("a deleted volume's integrity restriction is not retired yet", "volume", volume, "check", check)
	}
	return retired, nil
}

// retireDeletions tries retireDeleted for every deletion of the pool the
// record holds: after a crash, or while the OSDs still trim clones.
func (r *Runtime) retireDeletions(ctx context.Context) {
	var vols []string
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		for _, d := range tx.o.Deletions {
			if d.Pool == r.cfg.Pool {
				vols = append(vols, d.Volume)
			}
		}
		return nil
	})
	if err != nil {
		return
	}
	for _, v := range vols {
		if _, err := r.retireDeleted(ctx, v); err != nil {
			r.log.Warn("retiring a deleted volume's integrity restriction", "volume", v, "error", err)
		}
	}
}

// deleted returns the incident's retirements, by volume.
func (in *incidentRecord) deleted() []VolumeDeletion {
	var out []VolumeDeletion
	for _, v := range slices.Sorted(maps.Keys(in.Retired)) {
		r := in.Retired[v]
		out = append(out, VolumeDeletion{Volume: v, Incident: in.ID, At: r.At, Deletion: r.Deletion, ImageIDs: r.ImageIDs, Check: r.Check})
	}
	return out
}
