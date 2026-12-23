// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/subject"
)

// The exclusion of a lost host (FenceRequest.host_exclusion_required). A Fence
// cuts off every client it sees: one with a monitor session, a watch, a lock, or
// noted before. A client it never saw stays: its tickets work for hours after
// its user is deleted, and krbd shows nothing while it is cut off. So a Fence
// for a lost host answers OK only if it can prove that no such client is left:
//
//  1. a client writes only with a credential of a holder;
//  2. a holder's credential is good only from the addresses its caps name
//     (rbdconn.Caps: each grant is `network <ip>/32`, checked by the monitors
//     and the OSDs), and a holder without a cephx user never had a client;
//  3. attachment.Networks has every address that any credential of the holder
//     was ever good from: it is saved before caps that name one are set;
//  4. an address with a host-wide blocklist entry (a range, or ip:0/0), owed by
//     an obligation of this Fence and listed until 2106, serves no client.
//
// So the hosts are excluded if every address in Networks has such an entry, for
// each fenced holder that the record does not settle otherwise. Settled is:
//   - a holder that could never write (attachment.couldWrite): a read-only one,
//     and a migration target whose caps were never upgraded. A Fence of a
//     migration whose source's host is lost covers its target too, on a healthy
//     host whose address nobody names;
//   - an old writer of a finished writer handoff: the handoff excluded it before
//     the target could write, and the target has written on that since. The
//     Fence for the target's host needs no more of the source's. Of a handoff
//     that did not finish the record proves nothing;
//   - a holder released before the Fence: it is none any more, and its Unpublish
//     excluded it.
//
// But one whose exclusion a Fence asked for in vain stays to be proved, whatever
// happens to it later (attachment.HostPending). This
// is as strong as the blocklist by address itself: it cuts off a client by the
// address the client states, as it does for host_addresses.
//
// The provider adds no entry for an address that the Fence does not name: a
// healthy host may have it by now, and only the caller can tell. An address that
// is missing, or that is not to be blocklisted, therefore fails the Fence with
// HOST_ADDRESSES_REQUIRED, until an operator vouches for the exclusion and the
// call comes without host_exclusion_required. An attachment that was bound to
// another address before keeps that one in Networks, so it may be asked for though
// a healthy host has it by now: rare, and refused rather than guessed
// (docs/operations.md).

// hostCandidates are the attachments whose hosts a Fence up to upTo must
// exclude, of the holders it fenced; before is the state it found:
//   - those not fenced before;
//   - the newest: an earlier Fence of the same epoch may not have asked for it;
//   - those an earlier Fence asked for in vain (HostPending), also once released:
//     an Unpublish in between proves nothing about the host.
//
// But for the last, not those the record settles (the top of this file). Older
// ones were settled when they were fenced, those up to the base epoch of a
// delegation before it was accepted.
func hostCandidates(rec *record, before *subject.SubjectState, fenced map[string]bool, upTo int64) []string {
	var watermark, settled, newest int64
	if before != nil {
		watermark = before.FencedUpTo
		if d := before.Delegation; d != nil {
			settled = d.BaseEpoch
		}
	}
	for att := range fenced {
		if a := rec.Attachments[att]; a != nil {
			newest = max(newest, a.Epoch)
		}
	}
	var out []string
	for _, att := range slices.Sorted(maps.Keys(rec.Attachments)) {
		a := rec.Attachments[att]
		if a.Epoch > upTo || a.Epoch <= settled {
			continue
		}
		if a.HostPending || fenced[att] && (a.Epoch > watermark || a.Epoch == newest) && a.couldWrite() && !rec.handedOver(att) {
			out = append(out, att)
		}
	}
	return out
}

// couldWrite reports whether a credential of a may ever have had read-write
// caps: UpgradeBegun is saved before a migration target's caps are upgraded, so
// a Promote that died in between counts.
func (a *attachment) couldWrite() bool {
	return !a.ReadOnly && (a.Mode == subject.Active || a.Promoted || a.UpgradeBegun)
}

// handedOver reports whether att is an old writer that the volume's last writer
// handoff excluded, and finished.
func (r *record) handedOver(att string) bool {
	if r.Handoff == nil || r.Handoff.unfinished() {
		return false
	}
	_, old := r.Handoff.Old[att]
	return old
}

// excludeHosts proves the exclusion of the hosts of atts (the top of this
// file), after b obliged the addresses the Fence names; refused are those it did
// not blocklist. Its error is HOST_ADDRESSES_REQUIRED if there is no proof.
func (r *Runtime) excludeHosts(b *fenceBatch, rec *record, atts []string, refused []refusal) error {
	var why []string
	need := map[string]bool{}
	for _, att := range atts {
		a := rec.Attachments[att]
		if a.Serial > 0 && len(a.Networks) == 0 {
			why = append(why, "the addresses that attachment "+att+" was authorized from are not on record")
		}
		if a.Serial > 0 {
			for _, n := range a.Networks {
				need[n] = true
			}
		}
	}
	missing, err := b.joinStanding(slices.Sorted(maps.Keys(need)))
	if err != nil {
		return err
	}
	if err := b.establish(); err != nil {
		return err
	}
	if len(missing) > 0 {
		why = append(why, "a credential was good from "+strings.Join(missing, ", ")+", which no fence covers and host_addresses does not name")
	}
	for _, ref := range refused {
		why = append(why, fmt.Sprintf("%s is not blocklisted: %s", ref.addr, ref.why))
	}
	if len(why) > 0 {
		return callerOwn{refuse(eristatus.ReasonHostAddressesRequired, "volume %s is fenced, but the exclusion of the lost host is not established: %s", b.volume, strings.Join(why, "; "))}
	}
	return nil
}

// joinStanding makes b's Fence owe the host-wide entry of each of networks that
// has one, installed, so that it stays for this Fence when the others that owe it
// are released. It returns the networks without one, and adds no entry.
func (b *fenceBatch) joinStanding(networks []string) ([]string, error) {
	var missing, joined []string
	err := b.r.store.withObligations(b.ctx, func(tx *obligationTx) error {
		missing, joined = nil, nil
		changed := false
	next:
		for _, n := range networks {
			ip, err := hostIP(n)
			if err != nil {
				return err
			}
			for _, key := range []string{"range " + n, wholeHostKey(ip)} {
				e := tx.o.Entries[key]
				if e == nil || len(e.Refs) == 0 || !e.Installed {
					continue
				}
				if tx.owe(e, b.ref(hostHolder(ip))) != "" {
					changed = true
				}
				joined = append(joined, key)
				continue next
			}
			missing = append(missing, n)
		}
		if !changed {
			return nil
		}
		return tx.save()
	})
	if err != nil {
		return nil, fmt.Errorf("%w: joining the fences of the host: %w", errFenceNotKept, err)
	}
	for _, key := range joined {
		b.keys[key] = true
	}
	return missing, nil
}

// grantNetworks adds networks to those a's credentials are good from. The
// caller saves the record before it sets caps that name them.
func (a *attachment) grantNetworks(networks []string) {
	a.Networks = slices.Compact(slices.Sorted(slices.Values(slices.Concat(a.Networks, networks))))
}

// settleHosts records whether the hosts of the attachments up to upTo are to be
// excluded still: pending are.
func (r *record) settleHosts(upTo int64, pending []string) {
	for att, a := range r.Attachments {
		if a.Epoch <= upTo {
			a.HostPending = slices.Contains(pending, att)
		}
	}
}

// wholeHostKey is the entry key of every client of ip (ip:0/0).
func wholeHostKey(ip netip.Addr) string {
	return "addr " + netip.AddrPortFrom(ip, 0).String() + "/0"
}
