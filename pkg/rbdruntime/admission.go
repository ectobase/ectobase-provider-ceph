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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// New access and fence integrity. A Fence keeps a fenced client cut off
// only while its entry is listed; a new writer admitted while an owed entry
// is missing or listed shorter, or while the record that names the entries
// is lost, can write next to the fenced client. So every grant of new
// access to a volume (an AuthorizeHost that makes an attachment's user or
// widens its caps, a Promote) is made once the call has checked, against
// the OSD blocklist, that the pool's fence integrity holds:
//   - the record is readable (not errRecordLost);
//   - every installed entry is listed until 2106 (else reconcile adds a
//     missing one and opens its incident), and none is listed shorter that
//     an obligation of the pool (or of any pool) owes. An entry that is
//     only intended (entries.go) is of a fence under way: that is no
//     incident. One of the volume itself is finished first;
//   - no incident that touches the pool is open;
//   - no incident restricts the volume: one that implicates it and that
//     no operator resolved for it (volumeintegrity.go), even once its
//     fence part was acknowledged.
//
// The grant takes the monitors a second, so it holds no lock of the record,
// which every cell shares. Instead the record is read again after it, before
// the call answers. An incident that was recorded by then refuses the call and
// undoes the grant: the new access (an attachment's key) never leaves the
// provider. One recorded later is one after the grant, like that of a running
// workload. Every decision that refuses a grant is written to the record before it
// has any effect, so none is missed.
//
// A Publish, and an AuthorizeHost again of a binding that has its
// credential, give nothing new, and core repeats them at every resync: they
// check the record as it is (checkAdmission), without its lock and without
// a look at the blocklist, which the auditor compares with it.
//
// Cleanup (Unpublish, DeleteVolume), Fence and the operator's verbs never
// take this path: they stay available while integrity is not healthy.

// errAccessRefused: new access refused while the pool's fence integrity
// is not established, or the volume's (volumeintegrity.go). Its reason is
// INTEGRITY_INCIDENT (grpcError).
var errAccessRefused = errors.New("new access refused")

// access is new access to a volume that a call gives.
type access struct {
	// verb names the call.
	verb, volume string
	// grant gives it; undo takes it back when it is refused after all.
	grant func() error
	undo  func()
}

// grantUnderFenceIntegrity makes the grant of a, once the pool's fence
// integrity is verified, and verifies the record again before it returns (the
// top of this file); it refuses (errAccessRefused) otherwise, and while the
// record is lost (errRecordLost).
func (r *Runtime) grantUnderFenceIntegrity(ctx context.Context, a access) error {
	if err := r.checkFenceIntegrity(ctx, a.verb, a.volume); err != nil {
		return err
	}
	if r.granting != nil {
		r.granting()
	}
	if err := a.grant(); err != nil {
		return err
	}
	if err := faults.Hit("rbdruntime.grant.given"); err != nil {
		return err
	}
	if err := r.checkAdmission(a.verb, a.volume); err != nil {
		a.undo()
		return err
	}
	return nil
}

// errUserEnded: whoever cut the attachment off did not finish, and its present user
// gets no rights any more.
var errUserEnded = status.Error(codes.Unavailable, "a Fence of this attachment began and did not finish: its user gets no access any more; repeat the Fence")

// checkNotEnded is asked before a user that exists gets other caps, once
// attachment.RaisePending is on record: a user that an obligation names never gets
// rights again (errUserEnded). N of blockend.go is right only as long as that holds.
//
// Either this call or one that cuts off may have lost the volume's lock and go on. Two writes
// carry it, which Ceph refuses to a call that another one had the lock after (locked.operate):
// this one puts RaisePending on record only with the lock, and the other looks whether it
// still has the lock before it ends the user (cut). So whoever cuts off read RaisePending, and
// deletes the user, or its obligation was there before RaisePending was, and is found here.
// That this call writes first and looks afterwards is a second safeguard.
func (r *Runtime) checkNotEnded(id, att string, a *attachment) error {
	o, err := r.readFenceRecord()
	if err != nil {
		return err
	}
	if o.names(r.cfg.Pool, id, att, a.Serial) {
		return errUserEnded
	}
	return nil
}

// checkFenceIntegrity checks that new access to volume could be granted now:
// before a grant, and before a Promote answers that the source must end first,
// so that nobody ends it for a Promote that would be refused.
func (r *Runtime) checkFenceIntegrity(ctx context.Context, verb, volume string) error {
	err := r.verifyIntegrity(ctx, verb, volume)
	if errors.Is(err, errRecordLost) {
		return fmt.Errorf("%w: %s of volume %s: %w", errAccessRefused, verb, volume, err)
	}
	return err
}

func (r *Runtime) verifyIntegrity(ctx context.Context, verb, volume string) error {
	// A monitor that was added since may have made every credential useless.
	if _, err := r.cluster.clientRange(); err != nil {
		return err
	}
	o, err := r.readFenceRecord()
	if err != nil {
		return err
	}
	listed, err := r.cluster.blocklistEntries()
	if err != nil {
		return fmt.Errorf("%s of volume %s: verifying the pool's fence obligations: %w", verb, volume, err)
	}
	var res reconcileResult
	if keys := o.unsettled(listed, r.cfg.Pool, volume); len(keys) > 0 {
		// Judged under the record's lock, and mended.
		res, err = r.reconcile(ctx, nil, keys)
		r.report(res.incidents)
		if err = errors.Join(err, res.addErr); err != nil {
			return fmt.Errorf("%s of volume %s: verifying the pool's fence obligations: %w", verb, volume, err)
		}
		if o, err = r.readFenceRecord(); err != nil {
			return err
		}
	}
	if o.toEnumerate(r.cfg.Pool) {
		if err := r.store.withObligations(ctx, func(tx *obligationTx) error {
			o = tx.o
			return r.enumerate(tx)
		}); err != nil {
			return fmt.Errorf("%s of volume %s: %w", verb, volume, err)
		}
	}
	if err := admissible(o, res, r.cfg.Pool); err != nil {
		return fmt.Errorf("%w: %s of volume %s: %w", errAccessRefused, verb, volume, err)
	}
	// The volume's own restriction, independent of the pool's integrity: a
	// fence acknowledgement restores the pool's, never the volume's
	// (volumeintegrity.go).
	if err := volumeAdmissible(o, r.cfg.Pool, volume); err != nil {
		return fmt.Errorf("%s of volume %s: %w", verb, volume, err)
	}
	return nil
}

// unsettled returns the owed entries that listed does not have until 2106, and
// that a grant to volume of pool must not pass by: all but those of other
// volumes that are only intended and not listed at all. The call that adds one of
// those has not answered yet, or an audit finishes it.
func (o *obligations) unsettled(listed map[string]time.Time, pool, volume string) []string {
	var keys []string
	for _, key := range slices.Sorted(maps.Keys(o.Entries)) {
		e := o.Entries[key]
		until, ok := listed[key]
		if len(e.Refs) == 0 || ok && untilCephLatest(until) {
			continue
		}
		mine := false
		for _, ref := range e.Refs {
			mine = mine || ref.Pool == pool && ref.Volume == volume
		}
		if ok || e.Installed || mine {
			keys = append(keys, key)
		}
	}
	return keys
}

// admissible says why pool's fence integrity does not hold in o after the
// reconcile res, or nil when it does.
func admissible(o *obligations, res reconcileResult, pool string) error {
	if fi := integrityOf(o, pool); !fi.Healthy {
		return fmt.Errorf("FenceIntegrityHealthy=False (%s): %s", fi.Reason, fi.Message)
	}
	var owed []string
	for _, key := range res.failed {
		e := o.Entries[key]
		if e == nil || slices.Contains(owed, key) {
			continue
		}
		for _, ref := range e.Refs {
			if ref.Pool == pool || ref.Pool == anyPool {
				owed = append(owed, key)
				break
			}
		}
	}
	if len(owed) > 0 {
		return fmt.Errorf("the fence entries %s of standing obligations are not listed until 2106: a fenced client may write again", strings.Join(owed, ", "))
	}
	return nil
}

// checkAdmission checks, from the fence record as it is, that a volume's
// access is not refused: errAccessRefused while the pool's fence integrity
// or the volume's is not healthy.
// It takes no lock: an incident recorded right after the read is one that
// opened after the answer.
func (r *Runtime) checkAdmission(verb, volume string) error {
	o, err := r.readFenceRecord()
	if errors.Is(err, errRecordLost) {
		return fmt.Errorf("%w: %s of volume %s: %w", errAccessRefused, verb, volume, err)
	}
	if err != nil {
		return err
	}
	if fi := integrityOf(o, r.cfg.Pool); !fi.Healthy {
		return fmt.Errorf("%w: %s of volume %s: FenceIntegrityHealthy=False (%s): %s", errAccessRefused, verb, volume, fi.Reason, fi.Message)
	}
	if err := volumeAdmissible(o, r.cfg.Pool, volume); err != nil {
		return fmt.Errorf("%s of volume %s: %w", verb, volume, err)
	}
	return nil
}

// readFenceRecord reads the cluster's fence record without its lock.
func (r *Runtime) readFenceRecord() (*obligations, error) {
	h, err := r.cluster.fenceHome()
	if err != nil {
		return nil, err
	}
	sys, err := r.cluster.homeIOCtx(h)
	if err != nil {
		return nil, err
	}
	defer sys.Destroy()
	o, _, err := readObligations(sys.IOContext, h)
	return o, err
}
