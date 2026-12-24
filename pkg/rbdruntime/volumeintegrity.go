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
)

// Volume integrity. An incident (FenceIncident) has two parts, closed by
// two different operator acts:
//   - the fence part: the exclusion is restored. AcknowledgeIncident
//     closes it, once the entry is verified listed until 2106 again; the
//     pool's FenceIntegrityHealthy turns True on it (integrityOf);
//   - the volume part: every volume the incident implicates may hold
//     writes a fenced client made while its entry was not in force. Each
//     stays restricted until an operator investigated its data and
//     accepted it: a volume integrity resolution (ResolveVolumeIntegrity),
//     per volume, naming the incident. It is refused until the fence part
//     is acknowledged: exclusion first, then the data.
//
// A fence acknowledgement never resolves a volume.
//
// Which volumes an incident implicates:
//   - missing, shortened: the volumes of the entry's obligations when it
//     was found (incidentRecord.Volumes): a client fenced for one of them
//     may have written to it. A lost host's range shared by several volumes'
//     obligations implicates each of them;
//   - record-lost, and a missing or shortened entry of which an obligation
//     names no volume (one adopted when the record was re-established,
//     holder "recovered"): every volume of every pool of the cluster, for
//     the record that would say which had a fenced client is gone. The
//     volumes are those each pool's provider finds in its pool (its volume
//     records) the first time it looks after the incident opened, under the
//     record's lock (enumerateVolumes): at its next audit, grant or
//     operator verb, before any grant in the pool. Every volume that
//     existed when the record was lost still exists then (or was deleted);
//     one created in between was never published (new access is refused
//     while the record is lost and while the incident is unacknowledged)
//     and is included only conservatively. Until a pool is enumerated,
//     every volume of it is restricted (fail-closed).
//
// While a volume is restricted, new access to it (a Publish that makes an
// attachment's user, a Promote) is refused on every host, whatever the
// pool's FenceIntegrityHealthy says: grantUnderFenceIntegrity checks it
// under the fence record's lock, with the pool's integrity, so a
// restriction recorded concurrently lands before the check (refused) or
// after the grant. Cleanup (Unpublish, DeleteVolume), Fence and the
// operator's verbs stay available, and the pool's other volumes stay
// usable once the fence part is acknowledged.

// errVolumeIntegrityUnresolved: new access to a volume refused while an
// incident that implicates it is not resolved for it. Not transient
// (grpcError: UNSUPPORTED, the reason VolumeIntegrityUnresolved in the
// message).
var errVolumeIntegrityUnresolved = fmt.Errorf("%w: %s", errAccessRefused, ReasonVolumeIntegrityUnresolved)

// The reasons of VolumeIntegrity.
const (
	// ReasonVolumeIntegrityUnresolved: an incident implicates the volume,
	// and no operator resolved it for the volume.
	ReasonVolumeIntegrityUnresolved = "VolumeIntegrityUnresolved"
	// ReasonNoUnresolvedIncident: none does.
	ReasonNoUnresolvedIncident = "NoUnresolvedIncident"
)

// resolution is an operator's volume integrity resolution of one volume
// for one incident: who investigated the volume's data and accepted it,
// when, and what was checked.
type resolution struct {
	At   time.Time `json:"at"`
	By   string    `json:"by"`
	Note string    `json:"note"`
}

// allVolumes reports whether the incident implicates every volume of every
// pool: the record was lost, or an obligation of its entry names no volume.
func (in *incidentRecord) allVolumes() bool {
	return in.Kind == IncidentRecordLost || slices.Contains(in.Volumes, "")
}

// implicates reports whether the incident implicates volume of pool. An
// incident on every volume implicates each volume its pool's enumeration
// found, and every volume of a pool not enumerated yet.
func (in *incidentRecord) implicates(pool, volume string) bool {
	if volume != "" && slices.Contains(in.Volumes, volume) {
		return true
	}
	if !in.allVolumes() {
		return false
	}
	found, ok := in.Enumerated[pool]
	return !ok || slices.Contains(found, volume)
}

// restricts reports whether the incident restricts volume of pool: it
// implicates it, and no operator resolved it.
func (in *incidentRecord) restricts(pool, volume string) bool {
	return in.Resolutions[volume] == nil && in.Retired[volume] == nil && in.implicates(pool, volume)
}

// unresolved returns the volumes the incident implicates, known by name,
// that no operator resolved: those it names, and those the pools'
// enumerations found.
func (in *incidentRecord) unresolved() []string {
	vols := map[string]bool{}
	for _, v := range in.Volumes {
		if v != "" {
			vols[v] = true
		}
	}
	if in.allVolumes() {
		for _, found := range in.Enumerated {
			for _, v := range found {
				vols[v] = true
			}
		}
	}
	for v := range in.Retired {
		delete(vols, v)
	}
	for v := range in.Resolutions {
		delete(vols, v)
	}
	return slices.Sorted(maps.Keys(vols))
}

// unresolvedVolumes returns every volume, known by name, an incident of o
// restricts.
func unresolvedVolumes(o *obligations) []string {
	vols := map[string]bool{}
	for _, in := range o.Incidents {
		for _, v := range in.unresolved() {
			vols[v] = true
		}
	}
	return slices.Sorted(maps.Keys(vols))
}

// closed reports whether nothing of the incident is open: its fence part
// is acknowledged, and every volume it implicates resolved. An incident
// on every volume is never closed: a pool not enumerated yet has volumes
// it implicates.
func (in *incidentRecord) closed() bool {
	return in.Acknowledged != nil && !in.allVolumes() && len(in.unresolved()) == 0
}

// enumerateVolumes records, in every incident on every volume that pool
// has not been enumerated for, the volumes list finds in pool. It reports
// whether it changed o.
func (o *obligations) enumerateVolumes(pool string, list func() ([]string, error)) (bool, error) {
	var vols []string
	listed, changed := false, false
	for _, in := range o.Incidents {
		if !in.allVolumes() {
			continue
		}
		if _, ok := in.Enumerated[pool]; ok {
			continue
		}
		if !listed {
			var err error
			if vols, err = list(); err != nil {
				return changed, fmt.Errorf("listing the volumes of pool %s an incident implicates: %w", pool, err)
			}
			listed = true
		}
		if in.Enumerated == nil {
			in.Enumerated = map[string][]string{}
		}
		in.Enumerated[pool], changed = slices.Clone(vols), true
	}
	return changed, nil
}

// toEnumerate reports whether enumerateVolumes has something to record.
func (o *obligations) toEnumerate(pool string) bool {
	return slices.ContainsFunc(o.Incidents, func(in *incidentRecord) bool {
		_, ok := in.Enumerated[pool]
		return in.allVolumes() && !ok
	})
}

// enumerate is enumerateVolumes for the provider's pool, saved.
func (r *Runtime) enumerate(tx *obligationTx) error {
	changed, err := tx.o.enumerateVolumes(r.cfg.Pool, r.volumeIDs)
	if err != nil || !changed {
		return err
	}
	return tx.save()
}

// volumeIDs lists the volumes of the provider's pool: those with a record and
// a namespace. A record alone is of one that was never created (phaseUnborn), or
// that an Unpublish named after it was deleted.
func (r *Runtime) volumeIDs() ([]string, error) {
	created, err := r.cluster.namespaces()
	if err != nil {
		return nil, err
	}
	sys, err := r.cluster.ioctx(systemNamespace)
	if err != nil {
		return nil, err
	}
	defer sys.Destroy()
	ids := []string{}
	err = sys.ListObjects(func(oid string) {
		if id, ok := strings.CutPrefix(oid, recordPrefix); ok && slices.Contains(created, id) {
			ids = append(ids, id)
		}
	})
	slices.Sort(ids)
	return ids, err
}

// volumeAdmissible says why new access to volume of pool is refused by
// the incidents of o that restrict it (errVolumeIntegrityUnresolved), or
// nil when none does. It is independent of the pool's integrity.
func volumeAdmissible(o *obligations, pool, volume string) error {
	var ids []string
	for _, in := range o.Incidents {
		if in.restricts(pool, volume) {
			ids = append(ids, in.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	return fmt.Errorf("%w: volume %s is implicated by fence incident(s) %s: a fenced client may have written to it while its entry was not in force. Investigate its data, then resolve it per incident (volume resolve-integrity), once the incident's fence is acknowledged",
		errVolumeIntegrityUnresolved, volume, strings.Join(ids, ", "))
}

// VolumeIntegrity is a volume's integrity: False, reason
// VolumeIntegrityUnresolved, while an incident implicates it and no
// operator resolved it for the volume (core reports it as the Volume's
// FenceIntegrity=False/Incident).
type VolumeIntegrity struct {
	Healthy bool
	// Reason is VolumeIntegrityUnresolved when not Healthy, else
	// NoUnresolvedIncident.
	Reason string
	// Incidents are the ids of the incidents that restrict it.
	Incidents []string
}

// VolumeIntegrity returns volume's integrity, of the provider's pool.
func (r *Runtime) VolumeIntegrity(ctx context.Context, volume string) (VolumeIntegrity, error) {
	vi := VolumeIntegrity{Healthy: true, Reason: ReasonNoUnresolvedIncident}
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		if err := r.enumerate(tx); err != nil {
			return err
		}
		for _, in := range tx.o.Incidents {
			if in.restricts(r.cfg.Pool, volume) {
				vi.Incidents = append(vi.Incidents, in.ID)
			}
		}
		return nil
	})
	if len(vi.Incidents) > 0 {
		vi.Healthy, vi.Reason = false, ReasonVolumeIntegrityUnresolved
	}
	return vi, err
}

// VolumeRestriction is one volume an incident implicates.
type VolumeRestriction struct {
	Volume   string
	Incident string
	Kind     string
	At       time.Time
	// FenceAcknowledged: the incident's fence part is acknowledged, so the
	// volume may be resolved.
	FenceAcknowledged bool
	// Resolved is the resolution, Deleted the retirement on a verified
	// permanent deletion; both nil while the volume is restricted.
	Resolved *VolumeResolution
	Deleted  *VolumeDeletion
}

// VolumeResolution is an operator's volume integrity resolution.
type VolumeResolution struct {
	Volume   string
	Incident string
	At       time.Time
	By       string
	Note     string
}

// VolumeRestrictions returns, for every incident the record keeps, each
// volume it implicates by name (those it names, and those the pools'
// enumerations found), resolved or not. The volumes of a pool that an
// incident on every volume was not enumerated for yet are unknown here:
// they are listed once that pool's provider has looked (its next audit).
func (r *Runtime) VolumeRestrictions(ctx context.Context) ([]VolumeRestriction, error) {
	var out []VolumeRestriction
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		if err := r.enumerate(tx); err != nil {
			return err
		}
		for _, in := range tx.o.Incidents {
			vols := in.unresolved()
			vols = append(vols, slices.Collect(maps.Keys(in.Resolutions))...)
			vols = append(vols, slices.Collect(maps.Keys(in.Retired))...)
			slices.Sort(vols)
			for _, v := range vols {
				vr := VolumeRestriction{Volume: v, Incident: in.ID, Kind: in.Kind, At: in.At, FenceAcknowledged: in.Acknowledged != nil}
				if res := in.Resolutions[v]; res != nil {
					vr.Resolved = &VolumeResolution{Volume: v, Incident: in.ID, At: res.At, By: res.By, Note: res.Note}
				}
				if del := in.Retired[v]; del != nil {
					vr.Deleted = &VolumeDeletion{Volume: v, Incident: in.ID, At: del.At, Deletion: del.Deletion, ImageIDs: del.ImageIDs, Check: del.Check}
				}
				out = append(out, vr)
			}
		}
		return nil
	})
	return out, err
}

// errResolve: a volume integrity resolution the record does not support.
var errResolve = errors.New("refusing the volume integrity resolution")

// VolumeResolve is an operator's volume integrity resolution: the data of
// Volumes was investigated and accepted, for incident Incident.
type VolumeResolve struct {
	Incident string
	Volumes  []string
	// By is who investigated and accepts; Note what was checked.
	By, Note string
}

// ResolveVolumeIntegrity records the resolution of each named volume for
// the incident, durably in the fence record, which lifts that incident's
// restriction of the volume. It refuses (errResolve) without an incident,
// a volume, who or a note; an incident the record does not hold; one
// whose fence part is not acknowledged yet (restore the exclusion first:
// AcknowledgeIncident); a volume the incident does not implicate (a
// resolution naming another incident); and a volume resolved already for
// it. It returns the resolutions recorded.
func (r *Runtime) ResolveVolumeIntegrity(ctx context.Context, res VolumeResolve) ([]VolumeResolution, error) {
	if res.Incident == "" || len(res.Volumes) == 0 {
		return nil, fmt.Errorf("%w: name the incident and the volumes", errResolve)
	}
	if strings.TrimSpace(res.By) == "" || strings.TrimSpace(res.Note) == "" {
		return nil, fmt.Errorf("%w: say who investigated the volumes' data (by), and what was checked (the note)", errResolve)
	}
	var out []VolumeResolution
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		if err := r.enumerate(tx); err != nil {
			return err
		}
		var err error
		if out, err = tx.o.resolve(r.cfg.Pool, res, time.Now().UTC()); err != nil {
			return err
		}
		return tx.save()
	})
	if err != nil {
		return nil, err
	}
	r.log.Warn("volume integrity resolved by an operator", "incident", res.Incident, "volumes", res.Volumes, "by", res.By, "note", res.Note)
	return out, nil
}

// resolve records res in o (see ResolveVolumeIntegrity), pool being the
// operator's.
func (o *obligations) resolve(pool string, res VolumeResolve, now time.Time) ([]VolumeResolution, error) {
	i := slices.IndexFunc(o.Incidents, func(in *incidentRecord) bool { return in.ID == res.Incident })
	if i < 0 {
		return nil, fmt.Errorf("%w: the record holds no incident %s", errResolve, res.Incident)
	}
	in := o.Incidents[i]
	if in.Acknowledged == nil {
		return nil, fmt.Errorf("%w: incident %s's fence is not acknowledged: restore the exclusion first (fence acknowledge), then resolve its volumes", errResolve, in.ID)
	}
	var out []VolumeResolution
	vols := slices.Compact(slices.Sorted(slices.Values(res.Volumes)))
	for _, v := range vols {
		implicated := v != "" && slices.Contains(in.Volumes, v)
		if !implicated && in.allVolumes() {
			for _, found := range in.Enumerated {
				implicated = implicated || slices.Contains(found, v)
			}
		}
		if !implicated {
			hint := ""
			if in.allVolumes() {
				hint = fmt.Sprintf(" (it implicates every volume each pool's provider found once it opened; run this with the volume's --ceph-pool if pool %s is not the volume's)", pool)
			}
			return nil, fmt.Errorf("%w: incident %s does not implicate volume %s%s", errResolve, in.ID, v, hint)
		}
		if del := in.Retired[v]; del != nil {
			return nil, fmt.Errorf("%w: volume %s's restriction by incident %s is retired already: its image was verified permanently deleted (%s)", errResolve, v, in.ID, del.At.Format(time.RFC3339))
		}
		if prev := in.Resolutions[v]; prev != nil {
			return nil, fmt.Errorf("%w: volume %s is resolved for incident %s already (%s, by %s)", errResolve, v, in.ID, prev.At.Format(time.RFC3339), prev.By)
		}
	}
	if in.Resolutions == nil {
		in.Resolutions = map[string]*resolution{}
	}
	for _, v := range vols {
		in.Resolutions[v] = &resolution{At: now, By: res.By, Note: res.Note}
		out = append(out, VolumeResolution{Volume: v, Incident: in.ID, At: now, By: res.By, Note: res.Note})
	}
	o.trimIncidents()
	return out, nil
}
