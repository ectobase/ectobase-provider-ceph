// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"net/netip"
	"slices"
	"strings"

	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// epochOver reports whether epoch is over by the epochs of st alone: nothing at it is ever
// admitted again. Its Publish and its Promote are FENCED or STALE_EPOCH.
func epochOver(st *subject.SubjectState, epoch int64) bool {
	return st != nil && epoch > 0 && (epoch <= st.FencedUpTo || epoch < st.Active)
}

// compactQuestions is how many kept users one compact asks the monitors for.
const compactQuestions = 100

// compact drops from rec, the record of volume id under its lock, what decides
// nothing any more, so that it stays small however many epochs the volume goes
// through. It reports whether it changed rec. The caller's next write has it.
//
// A released attachment goes, with its tombstone, if all of this is so:
//   - its epoch is over. The epochs answer its late calls as the entry did, but for
//     one: its id at a new epoch is taken, and was CONFLICT. Core does not send that:
//     an id is that of one grant, and core never changes the epoch of a grant;
//   - it is none of the last two writers: what its host still says of its writes
//     counts for the next migration (record.said);
//   - its release left nothing to do (unfinished), and it has no user;
//   - no obligation names it, and none is for an address of it. An operator, or its
//     host's late word, still needs the entry to end that;
//   - it was not cut off for its host's UNSURE (Over): a repeated Unpublish has to
//     say so again (UnpublishResponse.excluded).
//
// What cannot be read now stays.
//
// The epoch of a released migration target that is over goes too. The tombstone of
// an attachment that was unpublished before any Publish stays: nothing here says of
// which epoch it was.
func (r *Runtime) compact(rec *record, id string) (changed bool) {
	st := rec.Tracker
	if st == nil {
		return false
	}
	targets := len(st.ReleasedTargets)
	st.ReleasedTargets = slices.DeleteFunc(st.ReleasedTargets, func(epoch int64) bool { return epochOver(st, epoch) })
	changed = len(st.ReleasedTargets) < targets
	ended := map[string]bool{}
	for att, a := range rec.Attachments {
		if a.Released && !a.Over && !a.unfinished() && epochOver(st, a.Epoch) && !slices.ContainsFunc(st.Writers, func(w subject.WriterState) bool { return w.ID == att }) {
			ended[att] = true
		}
	}
	if len(ended) == 0 {
		return changed
	}
	o, err := r.readFenceRecord()
	if err != nil {
		r.log.Warn("the volume's record keeps its ended attachments for now: the fence record cannot be read", "volume", id, "error", err)
		return changed
	}
	for _, e := range o.Entries {
		for _, ref := range e.Refs {
			if att, ok := strings.CutPrefix(ref.Holder, attachmentHolder("")); ok && ref.Volume == id {
				delete(ended, att)
			}
		}
	}
	blocked := func(ip netip.Addr) bool { return o.Entries[clientKey(ip)] != nil }
	asked := 0
	for att := range ended {
		a := rec.Attachments[att]
		if a.Binding != nil && blocked(a.Binding.Address) || slices.ContainsFunc(a.Addresses, blocked) {
			delete(ended, att)
			continue
		}
		if !a.UserKept {
			continue
		}
		// Whoever ended the block deleted the user first, and did not write it here.
		if asked++; asked > compactQuestions {
			delete(ended, att)
		} else if exists, _, err := r.cluster.userOn("client."+rbdconn.User(att, a.Serial), id); err != nil || exists {
			delete(ended, att)
		}
	}
	for att := range ended {
		delete(rec.Attachments, att)
	}
	st.ReleasedIDs = slices.DeleteFunc(st.ReleasedIDs, func(att string) bool { return ended[att] })
	return changed || len(ended) > 0
}
