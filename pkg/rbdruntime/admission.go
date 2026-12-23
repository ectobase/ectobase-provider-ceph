// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// New access and fence integrity. A Fence keeps a fenced client cut off
// only while its entry is listed; a new writer admitted while an owed entry
// is missing or listed shorter, or while the record that names the entries
// is lost, can write next to the fenced client. So every grant of new
// access to a volume (an AuthorizeHost that makes an attachment's user or
// widens its caps, a Promote) is made under the fence record's lock, once
// that lock's holder has checked, against the OSD blocklist, that the
// pool's fence integrity holds:
//   - the record is readable (not errRecordLost);
//   - every entry an obligation of the pool (or of any pool) owes is
//     listed until 2106 (reconcileEntries, which adds a missing one and
//     opens its incident);
//   - no incident that touches the pool is open;
//   - no incident restricts the volume: one that implicates it and that
//     no operator resolved for it (volumeintegrity.go), even once its
//     fence part was acknowledged.
//
// The auditor, every Fence and every operator verb record incidents only
// under that lock. Holding it from the check to the end of the grant
// orders an incident either before the check (the grant is refused) or
// after the grant (an incident about access already given, like that of a
// running workload). The grant is also conditional on the record's
// version (obligationTx.unchanged): had the lock been lost meanwhile and
// an incident recorded, the call fails before it answers, so the new
// access (an attachment's key) never leaves the provider.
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

// grantUnderFenceIntegrity runs grant, which gives a client new access to
// volume (verb names it), under the fence record's lock, once the pool's
// fence integrity is verified there; it refuses (errAccessRefused)
// otherwise, and while the record is lost (errRecordLost).
// A nil grant checks only.
func (r *Runtime) grantUnderFenceIntegrity(ctx context.Context, verb, volume string, grant func() error) error {
	var res reconcileResult
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		var err error
		if res, err = r.reconcileEntries(tx, nil); err != nil {
			return fmt.Errorf("%s of volume %s: verifying the pool's fence obligations: %w", verb, volume, err)
		}
		if err := r.enumerate(tx); err != nil {
			return fmt.Errorf("%s of volume %s: %w", verb, volume, err)
		}
		if err := admissible(tx.o, res, r.cfg.Pool); err != nil {
			return fmt.Errorf("%w: %s of volume %s: %w", errAccessRefused, verb, volume, err)
		}
		// The volume's own restriction, independent of the pool's
		// integrity: a fence acknowledgement restores the pool's, never
		// the volume's (volumeintegrity.go).
		if err := volumeAdmissible(tx.o, r.cfg.Pool, volume); err != nil {
			return fmt.Errorf("%s of volume %s: %w", verb, volume, err)
		}
		if grant == nil {
			// A check only (checkFenceIntegrity).
			return nil
		}
		if r.granting != nil {
			r.granting()
		}
		if err := grant(); err != nil {
			return err
		}
		return tx.unchanged()
	})
	r.report(res.incidents)
	if errors.Is(err, errRecordLost) {
		return fmt.Errorf("%w: %s of volume %s: %w", errAccessRefused, verb, volume, err)
	}
	return err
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

// checkFenceIntegrity checks, as grantUnderFenceIntegrity does, that new
// access to volume could be granted now: before a verb that takes
// irreversible steps first (a Promote's writer handoff cuts the source
// off), so that one refused for fence integrity cuts nothing off.
func (r *Runtime) checkFenceIntegrity(ctx context.Context, verb, volume string) error {
	return r.grantUnderFenceIntegrity(ctx, verb, volume, nil)
}

// checkAdmission checks, from the fence record as it is, that a volume's
// access is not refused: errAccessRefused while the pool's fence integrity
// or the volume's is not healthy; and, for the addresses of a host
// (networks), HOST_NOT_AUTHORIZED while a host-wide fence stands on one.
// It takes no lock: an incident recorded right after the read is one that
// opened after the answer.
func (r *Runtime) checkAdmission(verb, volume string, networks []string) error {
	o, err := r.readFenceRecord()
	if errors.Is(err, errRecordLost) {
		return fmt.Errorf("%w: %s of volume %s: %w", errAccessRefused, verb, volume, err)
	}
	if err != nil {
		return err
	}
	if key := o.fencedHost(networks); key != "" {
		return refuse(eristatus.ReasonHostNotAuthorized, "a host-wide fence stands on the host (%s): an operator releases it on evidence (fence release)", key)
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
