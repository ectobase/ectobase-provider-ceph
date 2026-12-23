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
)

// A lost fence record (errRecordLost) is never written anew by the
// provider: that would read every obligation it held as released. Only an
// operator re-establishes it, with ReestablishRecord, which keeps every
// fence the blocklist still shows and opens an incident that says what
// may have been lost.

// holderRecovered is the holder of an obligation adopted from the OSD
// blocklist when the record was re-established: its fence is unknown.
const holderRecovered = "recovered"

// reasonReestablished is the Reason of an adopted obligation.
const reasonReestablished = "RecordReestablished"

// errReestablish: a re-establishment the record does not need, or that
// names no note.
var errReestablish = errors.New("refusing to re-establish the fence record")

// Reestablished is what ReestablishRecord did.
type Reestablished struct {
	// Incident is the IncidentRecordLost it opened.
	Incident FenceIncident
	// Adopted are the obligations it recorded, one per entry the OSD
	// blocklist listed until 2106; Entries those entries.
	Adopted []string
	Entries []string
	// Preserved is the object the lost record's bytes were copied to, ""
	// when it had none.
	Preserved string
}

// ReestablishRecord writes the cluster's fence record anew, once it is
// lost (errRecordLost), on an operator's note; it refuses (errReestablish)
// while the record is valid. Every OSD blocklist entry listed until 2106
// (the only expiry the provider adds) is adopted as an obligation of no
// known volume (holder "recovered", any pool), released only on evidence
// like any other: no fence the blocklist still shows is lost. A fence
// whose entry was missing or listed shorter cannot be recovered: the
// record that named it is gone. So it also opens an IncidentRecordLost,
// which touches every pool, keeping FenceIntegrityHealthy False and new
// access refused until it is acknowledged. The lost record's bytes, if
// any, are copied to fence-obligations.<fsid>.lost-<time> first.
func (r *Runtime) ReestablishRecord(ctx context.Context, note string) (Reestablished, error) {
	var out Reestablished
	if strings.TrimSpace(note) == "" {
		return out, fmt.Errorf("%w: say what was verified, and by whom (the note)", errReestablish)
	}
	reestablish := func(l *locked, h fenceHome) error {
		l.mu.Lock()
		_, _, lost := readObligations(l.sys, h)
		raw, ver, err := readRaw(l.sys, h.oid)
		if err == nil {
			l.ver = ver
		}
		l.mu.Unlock()
		if err != nil {
			return err
		}
		if lost == nil {
			return fmt.Errorf("%w: the record %s is valid", errReestablish, h.oid)
		}
		if !errors.Is(lost, errRecordLost) {
			return lost
		}
		listed, err := r.cluster.blocklistEntries()
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if len(raw) > 0 {
			out.Preserved = h.oid + ".lost-" + now.Format("20060102T150405Z")
			if err := l.sys.WriteFull(out.Preserved, raw); err != nil {
				return fmt.Errorf("preserving the lost record as %s: %w", out.Preserved, err)
			}
		}
		o := &obligations{Version: obligationsVersion, FSID: h.fsid, Entries: map[string]*fenceEntry{}}
		for _, key := range slices.Sorted(maps.Keys(listed)) {
			if !untilCephLatest(listed[key]) {
				continue
			}
			kind, addr, _ := strings.Cut(key, " ")
			o.Seq++
			ref := &fenceRef{ID: newRecordID("", o.Seq), Seq: o.Seq, Pool: anyPool, Holder: holderRecovered, Reason: reasonReestablished, Since: now}
			o.Entries[key] = &fenceEntry{Range: kind == "range", Addr: addr, Refs: map[string]*fenceRef{ref.ID: ref}, Installed: true}
			out.Adopted, out.Entries = append(out.Adopted, ref.ID), append(out.Entries, key)
		}
		o.IncidentSeq = 1
		in := &incidentRecord{ID: newRecordID("incident-", o.Seq), N: 1, Kind: IncidentRecordLost, At: now,
			Obligations: slices.Clone(out.Adopted), Note: note}
		o.Incidents = []*incidentRecord{in}
		// The incident implicates every volume: this pool's are listed at
		// once, the others' by their providers (volumeintegrity.go).
		if _, err := o.enumerateVolumes(r.cfg.Pool, r.volumeIDs); err != nil {
			return err
		}
		if err := (&obligationTx{l: l, o: o}).save(); err != nil {
			return err
		}
		out.Incident = in.public()
		return nil
	}
	// With the entries' lock: an entry someone still adds would be listed
	// after the adoption, and owned by nobody.
	err := r.store.withEntries(ctx, false, func(func() error) error { return r.store.withFenceRecord(ctx, reestablish) })
	if err != nil {
		return Reestablished{}, err
	}
	r.log.Warn("the fence record was re-established by an operator", "incident", out.Incident.ID, "adopted", len(out.Adopted), "preserved", out.Preserved, "note", note)
	r.report([]FenceIncident{out.Incident})
	return out, nil
}

// readRaw reads object oid and its version.
func readRaw(ioctx *rados.IOContext, oid string) ([]byte, uint64, error) {
	st, err := ioctx.Stat(oid)
	if err != nil {
		return nil, 0, fmt.Errorf("reading %s: %w", oid, err)
	}
	buf := make([]byte, max(st.Size, 1))
	n, err := ioctx.Read(oid, buf, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("reading %s: %w", oid, err)
	}
	ver, err := ioctx.GetLastVersion()
	if err != nil {
		return nil, 0, err
	}
	return buf[:n], ver, nil
}
