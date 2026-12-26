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
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// How a Fence ends. What it leaves are its obligations: the blocked addresses of the
// clients that it cut off. They end by themselves (blockend.go), so Unfence mostly says
// only what is left. That the host let go of everything (host_let_go) releases none:
// Ceph shows by itself when a client can write no more, and what the host signs about its
// clients counts as ever (releaseClients).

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
	if req.GetForced() {
		return nil, status.Error(codes.Unimplemented, "no Fence can be ended by force yet")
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
		if rec.setSubject(rc) {
			if err := l.save(rec); err != nil {
				return err
			}
		}
		resp.Block, resp.Message = r.left(o, rec, r.fencedBy(id, req))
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
	return fmt.Sprintf("ectobase-ceph-volumeprovider fence release --ceph-keyring=PATH --ceph-pool=%s%s --obligation=%s --as-of=%d --evidence=EVIDENCE --note=TEXT (EVIDENCE: %s or %s)",
		r.cfg.Pool, home, strings.Join(ids, " --obligation="), asOf, EvidenceRebooted, EvidencePhysicallyFenced)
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
