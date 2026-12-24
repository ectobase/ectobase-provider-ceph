// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/ceph/go-ceph/rbd"
)

// reapBudget bounds how long a Publish, Unpublish or Fence removes
// snapshots; the rest waits for the next one, or the periodic reaper.
const reapBudget = 5 * time.Second

// reapVolumeBudget bounds how long the periodic reaper spends on one
// volume per round.
const reapVolumeBudget = 30 * time.Second

// reapSnapshots removes, for at most reapBudget, the snapshots of volume
// id's image, whose RBD image id is imageID, and logs them. ectobase makes
// no snapshots: every one is a holder's, which no cap can refuse (spec
// §10), and each keeps the data it pins in the pool, whose quota every
// volume shares. A failure is logged: it fails no call.
func (r *Runtime) reapSnapshots(ctx context.Context, id, imageID string) {
	ctx, cancel := context.WithTimeout(ctx, reapBudget)
	defer cancel()
	r.reap(ctx, id, imageID)
}

func (r *Runtime) reap(ctx context.Context, id, imageID string) {
	n, done, err := r.cluster.removeSnapshots(ctx, id, imageID, r.log)
	if err != nil {
		r.recoverFrom(err)
		r.log.Error("removing a holder's snapshots", "volume", id, "error", err)
	}
	if n > 0 || !done {
		r.log.Warn("removed snapshots a holder made", "volume", id, "snapshots", n, "allRemoved", done)
	}
}

// reapImage is reapSnapshots for the image in ioctx's namespace, by name.
func (r *Runtime) reapImage(ctx context.Context, id string, imageIDOf func() (string, error)) {
	imageID, err := imageIDOf()
	if errors.Is(err, rbd.ErrNotFound) {
		return
	}
	if err != nil {
		r.log.Error("removing a holder's snapshots", "volume", id, "error", err)
		return
	}
	r.reapSnapshots(ctx, id, imageID)
}

// reaper runs a round of reaping every Config.SnapshotReapInterval until
// stopped.
type reaper struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// startReaper starts the periodic reaper, unless the interval is negative.
func (r *Runtime) startReaper() *reaper {
	ctx, cancel := context.WithCancel(context.Background())
	rp := &reaper{cancel: cancel}
	if r.cfg.SnapshotReapInterval < 0 {
		return rp
	}
	rp.wg.Add(1)
	go func() {
		defer rp.wg.Done()
		t := time.NewTicker(r.cfg.SnapshotReapInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				r.reapAll(ctx)
			}
		}
	}()
	return rp
}

func (rp *reaper) stop() {
	rp.cancel()
	rp.wg.Wait()
}

// reapAll is one round: every volume with a record, its snapshots removed
// and its image checked against the record (checkImage). For that it takes no
// record lock: it changes only the image's header, which a concurrent
// purge or import removes or recreates at worst.
func (r *Runtime) reapAll(ctx context.Context) {
	sys, err := r.cluster.ioctx(systemNamespace)
	if err != nil {
		r.log.Error("listing the volumes to reap", "error", err)
		return
	}
	defer sys.Destroy()
	var ids []string
	if err := sys.ListObjects(func(oid string) {
		if id, ok := strings.CutPrefix(oid, recordPrefix); ok {
			ids = append(ids, id)
		}
	}); err != nil {
		r.recoverFrom(err)
		r.log.Error("listing the volumes to reap", "error", err)
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		rec, _, err := readRecord(sys.IOContext, recordPrefix+id)
		if err != nil || rec == nil {
			continue
		}
		if rec.unfinished() {
			// What tidyLater did not finish.
			if err := r.tidyVolume(ctx, id); err != nil {
				r.recoverFrom(err)
				r.log.Warn("deleting the users of released attachments", "volume", id, "error", err)
			}
		}
		if rec.Phase != phaseReady {
			continue
		}
		if ok, err := r.cluster.namespaceExists(id); err != nil || !ok {
			continue
		}
		ioctx, err := r.cluster.ioctx(id)
		if err != nil {
			continue
		}
		vctx, cancel := context.WithTimeout(ctx, reapVolumeBudget)
		r.reapImage(vctx, id, func() (string, error) { return r.checkImage(ioctx.IOContext, id, rec) })
		cancel()
		ioctx.Destroy()
	}
}
