// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// The limit of a cell's fence obligations (Config.FenceObligationLimit). Every
// obligation of every cell is in the cluster's one record, which each change
// rewrites and each grant reads, and an entry on the OSD blocklist, which every
// OSD map carries. A cell that makes them without end slows all others down.
//
// At the limit, a cell gets no new authority and adds none itself: its new
// Publish, a Delegate for it, a newer host binding of a credential in use, and
// its own Fence are refused, and its hosts are not Ready (AssessHosts). Nothing
// that takes authority away waits for it: central's Fence, Unfence and release of
// a base grant, and every Unpublish, also a cell's. Those may go past the limit.

// cellOf is the UID of the cell that an obligation of holder counts for: of an
// attachment, the one it was authorized in; else the one the volume is, or was
// last, used in. "" if the record names none.
func (r *record) cellOf(holder string) string {
	if r == nil {
		return ""
	}
	if att, ok := strings.CutPrefix(holder, attachmentHolder("")); ok {
		if a := r.Attachments[att]; a != nil && a.Binding != nil {
			return a.Binding.CellUID
		}
	}
	if r.Tracker != nil && r.Tracker.Delegation != nil && r.Tracker.Delegation.CellUID != "" {
		return r.Tracker.Delegation.CellUID
	}
	cell, epoch := "", int64(0)
	for _, a := range r.Attachments {
		if a.Binding != nil && a.Epoch > epoch {
			cell, epoch = a.Binding.CellUID, a.Epoch
		}
	}
	return cell
}

// byCell counts the standing obligations by cell.
func (o *obligations) byCell() map[string]int {
	n := map[string]int{}
	for _, e := range o.Entries {
		for _, ref := range e.Refs {
			n[ref.Cell]++
		}
	}
	return n
}

// checkObligationLimit refuses a call that gives cell authority while cell is
// at the limit.
func (r *Runtime) checkObligationLimit(cell string) error {
	o, err := r.readFenceRecord()
	if errors.Is(err, errRecordLost) {
		return fmt.Errorf("%w: %w", errAccessRefused, err)
	}
	if err != nil {
		return err
	}
	return r.withinLimit(o.byCell()[cell], 0)
}

// withinLimit refuses a call of a cell with have obligations that adds adding.
func (r *Runtime) withinLimit(have, adding int) error {
	if have < r.cfg.FenceObligationLimit && have+adding <= r.cfg.FenceObligationLimit {
		return nil
	}
	return callerOwn{refuse(eristatus.ReasonProviderNotReady, "%s", limitMessage(have, r.cfg.FenceObligationLimit))}
}

func limitMessage(have, limit int) string {
	return fmt.Sprintf("the cell has %d outstanding fence obligations, and its limit is %d: a storage operator releases them on evidence (fence release)", have, limit)
}

// checkFenceLimit refuses cell's own Fence of volume id while cell is at the
// limit, or if its addresses go past it. One that was taken before (again) is
// not refused when it is repeated, unless it names more addresses.
func (r *Runtime) checkFenceLimit(cell, id, reason string, upTo int64, again bool, addrs []string) error {
	o, err := r.readFenceRecord()
	if err != nil {
		return err
	}
	owed := map[string]bool{}
	for key, e := range o.Entries {
		for _, ref := range e.Refs {
			if ref.Pool == r.cfg.Pool && ref.Volume == id && ref.Reason == reason && ref.UpTo == upTo {
				again, owed[key] = true, true
			}
		}
	}
	adding := 0
	for _, n := range hostRangesOf(addrs) {
		if !owed["range "+n] {
			adding++
		}
	}
	if again && adding == 0 {
		return nil
	}
	return r.withinLimit(o.byCell()[cell], adding)
}
