// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// How a Fence ends. What it leaves are its obligations: the blocked addresses of the
// clients that it cut off. They end by themselves (blockend.go), so Unfence mostly says
// only what is left. That the host let go of everything (host_let_go) releases none:
// Ceph shows by itself when a client can write no more, and what the host signs about its
// clients counts as ever (releaseClients). A forced Unfence takes them away.

const (
	blockStands       = volumeruntimev1alpha1.FenceBlock_FENCE_BLOCK_STANDS
	blockEndsByItself = volumeruntimev1alpha1.FenceBlock_FENCE_BLOCK_ENDS_BY_ITSELF
	blockLifted       = volumeruntimev1alpha1.FenceBlock_FENCE_BLOCK_LIFTED
)

// Unfence says what is left of a Fence:
//   - STANDS: it is not in effect yet, or only an operator can release one of its
//     obligations;
//   - ENDS_BY_ITSELF: obligations stand, and Ceph will show when they can go;
//   - LIFTED: there is none, or the volume is gone.
//
// A forced one releases them first (force).
//
// While the cluster's fence record is lost it fails: nobody knows what is left.
func (r *Runtime) Unfence(ctx context.Context, req *volumeruntimev1alpha1.UnfenceRequest) (*volumeruntimev1alpha1.UnfenceResponse, error) {
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	id := req.GetVolumeId()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	resp := &volumeruntimev1alpha1.UnfenceResponse{Block: blockLifted}
	err := r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		o, err := r.readFenceRecord()
		if err != nil {
			return err
		}
		rc, err := rec.subject(id)
		if err != nil {
			return err
		}
		fenced, err := rc.Unfence(req)
		if err != nil {
			return err
		}
		if !fenced {
			resp.Block, resp.Message = blockStands, "the Fence is not in effect yet"
			return nil
		}
		of := r.fencedBy(id, req)
		switch {
		case req.GetForced():
			if err := r.force(ctx, l, rec, rc, o, id, req, of); err != nil {
				return err
			}
			if o, err = r.readFenceRecord(); err != nil {
				return err
			}
		case rec.setSubject(rc):
			if err := l.save(rec); err != nil {
				return err
			}
		}
		resp.Block, resp.Message = r.left(o, rec, of)
		return nil
	})
	if errors.Is(err, errNoVolume) {
		// Its blocks end by themselves, or by fence release.
		_, err = r.readFenceRecord()
	}
	if err != nil {
		return nil, r.answer("Unfence", id, req.GetDelegation(), err)
	}
	return resp, nil
}

// force ends the Fence of req, an operator's order, whether or not its clients are gone:
//
//  1. the attachments that the Fence ends, and did not cut off yet, lose their users and
//     their locks of the image, and nobody is blocked (end). Of those that it cut off, the
//     kept user goes: no block may go while one can log in;
//  2. the record says so, and that the Fence is lifted, so a late one blocks nobody;
//  3. the obligations that of selects are released, and their entries go, but for one that
//     another obligation needs.
//
// The call repeated goes on where one died. Then an entry may be left that has no
// obligation any more; it goes here too, not only with the next audit. A block that was
// adopted stays (left): whose it is nobody knows, and it may be another Fence's.
func (r *Runtime) force(ctx context.Context, l *locked, rec *record, rc *subject.Record, o *obligations, id string, req *volumeruntimev1alpha1.UnfenceRequest, of func(*fenceRef) bool) error {
	upTo := req.GetUpToEpoch()
	var ended []string
	// Else the caller has no right to the volume now, and ends what it blocked before.
	if st := rc.State(); st != nil && st.LiftedUpTo >= upTo {
		ended = rec.uncut(rec.endedBy(st, upTo))
	}
	if err := r.end(l, rec, id, ended, false); err != nil {
		return err
	}
	for _, e := range o.Entries {
		for _, f := range e.Refs {
			att, ok := strings.CutPrefix(f.Holder, attachmentHolder(""))
			if a := rec.Attachments[att]; ok && a != nil && of(f) {
				if err := r.dropKept(id, att, a); err != nil {
					return err
				}
			}
		}
	}
	if err := faults.Hit("rbdruntime.unfence.revoked"); err != nil {
		return err
	}
	rec.setFenced(rc)
	if err := l.save(rec); err != nil {
		return err
	}
	if err := faults.Hit("rbdruntime.unfence.recorded"); err != nil {
		return err
	}
	addresses := rec.clientKeys()
	var ids, drop []string
	if err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		ids, drop = nil, nil
		for key, e := range tx.o.Entries {
			if len(e.Refs) == 0 && addresses[key] {
				drop = append(drop, key)
			}
			for ref, f := range e.Refs {
				if of(f) {
					ids = append(ids, ref)
				}
			}
		}
		if len(ids) == 0 {
			return nil
		}
		slices.Sort(ids)
		freed, _ := tx.o.release(releaseRecord{At: time.Now().UTC(), Obligations: ids, AsOf: tx.o.Seq, Evidence: EvidenceForced,
			Note: fmt.Sprintf("the Fence of volume %s up to epoch %d was ended by force (assignment %s)", id, upTo, cmp.Or(req.GetDelegation().GetAssignmentUid(), "none: central"))})
		drop = append(drop, freed...)
		return tx.save()
	}); err != nil {
		return err
	}
	if err := faults.Hit("rbdruntime.unfence.released"); err != nil {
		return err
	}
	removed, kept, err := r.finishRelease(drop)
	if err != nil {
		return err
	}
	r.log.Warn("an operator ended a Fence by force: a client of it that lives may write beside the next holder", "volume", id, "upToEpoch", upTo,
		"notBlocked", ended, "obligations", ids, "removed", removed, "kept", kept)
	return nil
}

// fencedBy selects the obligations of the Fence of volume id that req is about, and with
// ends_delegation those of the Fences that the cell made under that delegation. An
// assignment may have had the volume twice: a later range is not meant.
func (r *Runtime) fencedBy(id string, req *volumeruntimev1alpha1.UnfenceRequest) func(*fenceRef) bool {
	own, upTo, ends := req.GetDelegation().GetAssignmentUid(), req.GetUpToEpoch(), req.GetEndsDelegation()
	return func(f *fenceRef) bool {
		if f.Pool != r.cfg.Pool || f.Volume != id || f.UpTo == 0 {
			return false
		}
		return f.Assignment == own && f.UpTo == upTo ||
			ends != nil && f.Assignment == ends.GetAssignmentUid() && f.UpTo <= ends.GetUpToEpoch()
	}
}

// left says what stands of the obligations that of selects, of the volume of rec.
//
// One that was adopted when the lost fence record was made anew names no volume. It
// counts if it is for an address of any attachment on the volume's record, though it may
// be another Fence's: an attachment stays on record as long as there is an entry for an
// address of it (compact).
func (r *Runtime) left(o *obligations, rec *record, of func(*fenceRef) bool) (volumeruntimev1alpha1.FenceBlock, string) {
	addresses := rec.clientKeys()
	var ending, held, why []string
	removing, asOf := false, uint64(0)
	hold := func(e *fenceEntry, id, reason string) {
		held = append(held, id)
		if !slices.Contains(why, reason) {
			why = append(why, reason)
		}
		// The least that fence release takes: it refuses what misses a later one of e.
		for _, f := range e.Refs {
			asOf = max(asOf, f.Seq)
		}
	}
	never := sync.OnceValue(r.endsNoBlock)
	for _, key := range slices.Sorted(maps.Keys(o.Entries)) {
		e := o.Entries[key]
		if len(e.Refs) == 0 && addresses[key] {
			removing = true
		}
		for _, id := range slices.Sorted(maps.Keys(e.Refs)) {
			switch f := e.Refs[id]; {
			case f.Holder == holderRecovered && addresses[key]:
				hold(e, id, "the cluster's fence record was lost, so nobody knows which Fence made them")
			case !of(f):
			case e.Range || f.endingUsers() == nil:
				hold(e, id, "they do not name their users")
			case never() != "":
				hold(e, id, never())
			default:
				ending = append(ending, id)
			}
		}
	}
	switch {
	case len(held) > 0:
		return blockStands, fmt.Sprintf("a storage operator has to release the fence obligations %s, because %s: %s",
			strings.Join(held, ", "), strings.Join(why, ", and "), r.releaseCommand(held, asOf))
	case len(ending) > 0:
		return blockEndsByItself, fmt.Sprintf("the fence obligations %s end once every OSD shows that their clients can write no more", strings.Join(ending, ", "))
	case removing:
		return blockEndsByItself, "a released entry is being taken off the OSD blocklist"
	}
	return blockLifted, ""
}

// releaseCommand is the operator's command that releases the obligations ids.
func (r *Runtime) releaseCommand(ids []string, asOf uint64) string {
	home := ""
	if r.cfg.FenceRecordPool != "" {
		home = " --fence-record-pool=" + r.cfg.FenceRecordPool
	}
	return fmt.Sprintf("ectobase-ceph-volumeprovider fence release --ceph-keyring=PATH --ceph-pool=%s%s --obligation=%s --as-of=%d --evidence=EVIDENCE --note=TEXT (EVIDENCE: %s or %s once that is so; %s if nobody can know, and then a client that lives may write again)",
		r.cfg.Pool, home, strings.Join(ids, " --obligation="), asOf, EvidenceRebooted, EvidencePhysicallyFenced, EvidenceForced)
}

// clientKeys are the entries for the addresses of r's attachments.
func (r *record) clientKeys() map[string]bool {
	keys := map[string]bool{}
	for _, a := range r.Attachments {
		for _, ip := range a.Addresses {
			keys[clientKey(ip)] = true
		}
		if a.Binding != nil && a.Binding.Address.IsValid() {
			keys[clientKey(a.Binding.Address)] = true
		}
	}
	return keys
}

// cephCheck is whether Ceph was too old to end a block, and when it was asked.
type cephCheck struct {
	mu  sync.Mutex
	old bool
	at  time.Time
}

// cephCheckAge is how long that answer counts: the question reads every user.
const cephCheckAge = 10 * time.Minute

// endsNoBlock says why no block ends by itself here, "" if they do.
func (r *Runtime) endsNoBlock() string {
	if r.cfg.KeepFenceBlocks {
		return "the provider runs with --end-fence-blocks=false"
	}
	c := &r.cephCheck
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Since(c.at) >= cephCheckAge {
		// Any other error passes: the next pass asks again.
		if _, err := r.ender.ceph.ticketState(); err == nil || errors.Is(err, errNoTicketState) {
			c.old, c.at = err != nil, time.Now()
		}
	}
	if c.old {
		return "Ceph is older than 20.2.4"
	}
	return ""
}
