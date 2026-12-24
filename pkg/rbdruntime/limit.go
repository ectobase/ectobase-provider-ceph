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
// At the limit, a cell gets no new authority: its new Publish, a Delegate for it,
// and a newer host binding of a credential in use are refused, and its hosts are not
// Ready (AssessHosts). Nothing that takes authority away waits for it: no Fence,
// Unfence or Unpublish is refused, also not a cell's. Those may go past the limit.
//
// The entry that cuts off an attachment's clients counts only until it was read back.
// From then on it owes nothing: it needs no word of a host, and no operator, however
// long it stands. Else a cell would get no more authority after that many of its
// attachments were on hosts that crashed. How many stand is told apart
// (FenceIntegrity.ClientBlocks).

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

// byCell counts the standing obligations by cell, but for the entries in effect that
// cut off an attachment's clients, which blocks counts.
func (o *obligations) byCell() (n map[string]int, blocks int) {
	n = map[string]int{}
	for _, e := range o.Entries {
		if e.Installed && e.ofClients() && len(e.Refs) > 0 {
			blocks++
			continue
		}
		for _, ref := range e.Refs {
			n[ref.Cell]++
		}
	}
	return n, blocks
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
	n, _ := o.byCell()
	if n[cell] < r.cfg.FenceObligationLimit {
		return nil
	}
	return callerOwn{refuse(eristatus.ReasonProviderNotReady, "%s", limitMessage(n[cell], r.cfg.FenceObligationLimit))}
}

func limitMessage(have, limit int) string {
	return fmt.Sprintf("the cell has %d outstanding fence obligations, and its limit is %d: each ends once its block is in effect (the Fence repeated, or an audit), or when a storage operator releases it on evidence (fence release)", have, limit)
}
