// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"
)

// Evidence is what an operator verified before releasing a fence
// obligation: that the fenced client can no longer write, for as long as
// its entry would otherwise stand. Its user deleted, its Host object
// deleted, its Host's Lease expired, the time passed or the Host Ready
// again prove none of that, and are no evidence.
type Evidence string

const (
	// EvidenceUnmapped: the fenced attachment's device was unmapped on its
	// host and no operation of it is outstanding (verified there). Only
	// for an attachment's obligation; its user must be gone.
	EvidenceUnmapped Evidence = "unmapped"
	// EvidenceRebooted: the fenced client's host rebooted (or its kernel
	// client was otherwise eliminated), verified. An attachment's user
	// must be gone.
	EvidenceRebooted Evidence = "rebooted"
	// EvidencePhysicallyFenced: the host was fenced independently, at the
	// power or the network, and restarts under control.
	EvidencePhysicallyFenced Evidence = "physically-fenced"
)

// Evidences are the Evidence values, for flags and messages.
var Evidences = []Evidence{EvidenceUnmapped, EvidenceRebooted, EvidencePhysicallyFenced}

// FenceObligation is one standing fence obligation: one entry owed for
// one fence of a volume's holder.
type FenceObligation struct {
	// ID is immutable and unique: a release names it.
	ID string
	// Seq orders the obligations: a later fence has a larger one.
	Seq    uint64
	Pool   string
	Volume string
	// Cell is the UID of the ComputeCell it counts for (limit.go), if known.
	Cell string
	// Holder is attachment/<id>, client/<gid> or host/<ip>.
	Holder string
	Reason string
	UpTo   int64
	Since  time.Time
	// Entry is its blocklist entry ("addr ip:port/nonce", "range
	// ip/bits"); SharedWith the other obligations that owe it.
	Entry      string
	SharedWith []string
	// Until is the entry's expiry as Ceph lists it (cephLatest,
	// 2106-02-07T06:28:15Z, once installed); nil when it is not listed.
	Until *time.Time
	// Installed: the entry was seen listed until 2106, and not found
	// missing or shorter since.
	Installed bool
	// OpenIncidents are the ids of the entry's open incidents.
	OpenIncidents []string
}

// FenceObligations returns every standing fence obligation of the
// cluster, every pool's, by id, and the record's Seq: a release names it
// as AsOf.
func (r *Runtime) FenceObligations(ctx context.Context) ([]FenceObligation, uint64, error) {
	var out []FenceObligation
	var seq uint64
	listed, err := r.cluster.blocklistEntries()
	if err != nil {
		return nil, 0, err
	}
	err = r.store.withObligations(ctx, func(tx *obligationTx) error {
		seq = tx.o.Seq
		for key, e := range tx.o.Entries {
			var open []string
			for _, in := range tx.o.Incidents {
				if in.Entry == key && in.Acknowledged == nil {
					open = append(open, in.ID)
				}
			}
			var until *time.Time
			if u, ok := listed[key]; ok {
				u = u.UTC()
				until = &u
			}
			for id, ref := range e.Refs {
				o := FenceObligation{ID: id, Seq: ref.Seq, Pool: ref.Pool, Volume: ref.Volume, Cell: ref.Cell, Holder: ref.Holder, Reason: ref.Reason,
					UpTo: ref.UpTo, Since: ref.Since, Entry: key, Until: until, Installed: e.Installed, OpenIncidents: open}
				for other := range e.Refs {
					if other != id {
						o.SharedWith = append(o.SharedWith, other)
					}
				}
				slices.Sort(o.SharedWith)
				out = append(out, o)
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	slices.SortFunc(out, func(a, b FenceObligation) int { return cmp.Compare(a.Seq, b.Seq) })
	return out, seq, nil
}

// FenceRelease is an operator's release of fence obligations.
type FenceRelease struct {
	// Obligations are the ids released (FenceObligation.ID).
	Obligations []string
	// AsOf is the record's Seq when the operator listed the obligations
	// (FenceObligations): the release is refused when an entry of one of
	// them gained an obligation since, which the evidence predates.
	AsOf uint64
	// Evidence is what the operator verified; Note says what, and who.
	Evidence Evidence
	Note     string
}

// FenceReleased is what a release did.
type FenceReleased struct {
	// Obligations are the obligations released.
	Obligations []string
	// Removed are the entries removed from the blocklist; Kept those that
	// stay for another obligation.
	Removed, Kept []string
}

// errRelease: a release that the evidence does not support, or that is
// stale.
var errRelease = errors.New("refusing the release")

// ReleaseFence releases fence obligations on evidence (FenceRelease), and
// removes every blocklist entry no other obligation needs. It is
// conditional on what the operator saw: it refuses (errRelease) an id
// that is not standing, and an entry of a named obligation that gained
// an obligation after AsOf that the release does not name, for the
// evidence predates that later fence. It also refuses without a known
// Evidence, without a note, an evidence that does not fit an obligation
// (unmapped is an attachment's), and an attachment's obligation while its
// user exists: its credentials are not revoked. Nothing else releases an
// obligation: not Unfence, an Unpublish, a DeleteVolume, nor time; but an
// Unpublish with core's holder_released releases its attachment's writer
// handoff obligations (releaseHolder).
func (r *Runtime) ReleaseFence(ctx context.Context, rel FenceRelease) (FenceReleased, error) {
	var out FenceReleased
	if !slices.Contains(Evidences, rel.Evidence) {
		return out, fmt.Errorf("%w: evidence %q: want one of %s", errRelease, rel.Evidence, evidenceList())
	}
	if strings.TrimSpace(rel.Note) == "" {
		return out, fmt.Errorf("%w: say what was verified, and by whom (the note)", errRelease)
	}
	if len(rel.Obligations) == 0 {
		return out, fmt.Errorf("%w: name the obligations, by id", errRelease)
	}
	if rel.AsOf == 0 {
		return out, fmt.Errorf("%w: name the record's seq you listed them at (as of)", errRelease)
	}
	named := map[string]bool{}
	for _, id := range rel.Obligations {
		named[id] = true
	}
	var drop []string
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		if rel.AsOf > tx.o.Seq {
			return fmt.Errorf("%w: as of %d, but the record is at %d", errRelease, rel.AsOf, tx.o.Seq)
		}
		found := map[string]*fenceRef{}
		for _, e := range tx.o.Entries {
			for id, ref := range e.Refs {
				if named[id] {
					found[id] = ref
				}
			}
		}
		for _, id := range slices.Sorted(maps.Keys(named)) {
			if found[id] == nil {
				return fmt.Errorf("%w: obligation %s is not standing (released, or never recorded): list the obligations again", errRelease, id)
			}
		}
		for _, key := range slices.Sorted(maps.Keys(tx.o.Entries)) {
			e := tx.o.Entries[key]
			mine := false
			for id := range e.Refs {
				mine = mine || named[id]
			}
			if !mine {
				continue
			}
			for id, ref := range e.Refs {
				if !named[id] && ref.Seq > rel.AsOf {
					return fmt.Errorf("%w: entry %s gained obligation %s (%s of volume %s, %s, seq %d) after %d, which the evidence predates: list the obligations again, verify, and name it too or leave the entry",
						errRelease, key, id, ref.Holder, ref.Volume, ref.Reason, ref.Seq, rel.AsOf)
				}
			}
		}
		for _, id := range slices.Sorted(maps.Keys(found)) {
			if err := r.releasable(found[id], rel.Evidence); err != nil {
				return fmt.Errorf("%w: %s: %w", errRelease, id, err)
			}
		}
		out.Obligations = slices.Sorted(maps.Keys(found))
		for _, key := range slices.Sorted(maps.Keys(tx.o.Entries)) {
			e := tx.o.Entries[key]
			n := len(e.Refs)
			for id := range named {
				delete(e.Refs, id)
			}
			switch {
			case len(e.Refs) == n:
			case len(e.Refs) == 0:
				drop = append(drop, key)
			default:
				out.Kept = append(out.Kept, key)
			}
		}
		tx.o.Released = append(tx.o.Released, releaseRecord{At: time.Now().UTC(), Obligations: out.Obligations, AsOf: rel.AsOf, Evidence: rel.Evidence, Note: rel.Note, Removed: drop})
		if len(tx.o.Released) > releaseHistory {
			tx.o.Released = tx.o.Released[len(tx.o.Released)-releaseHistory:]
		}
		// The entries without an obligation are saved first: a crash
		// before they are removed leaves them to the auditor, never an
		// entry whose obligation stands unlisted.
		return tx.save()
	})
	if err == nil {
		var kept []string
		out.Removed, kept, err = r.finishRelease(drop)
		out.Kept = append(out.Kept, kept...)
	}
	if err != nil {
		return FenceReleased{}, err
	}
	r.log.Warn("released fence obligations on an operator's evidence", "obligations", out.Obligations, "asOf", rel.AsOf, "evidence", rel.Evidence, "note", rel.Note, "removed", out.Removed, "kept", out.Kept)
	return out, nil
}

// releasable checks that evidence fits the obligation ref.
func (r *Runtime) releasable(ref *fenceRef, evidence Evidence) error {
	att, isAttachment := strings.CutPrefix(ref.Holder, "attachment/")
	if evidence == EvidenceUnmapped && !isAttachment {
		return fmt.Errorf("evidence %s is an attachment's; %s needs %s or %s", evidence, ref.Holder, EvidenceRebooted, EvidencePhysicallyFenced)
	}
	if isAttachment && evidence != EvidencePhysicallyFenced {
		ok, err := r.credentialExists(ref.Volume, att, ref.Reason)
		if err != nil {
			return err
		}
		if ok {
			return fmt.Errorf("the attachment %s has a cephx user: its credentials are not revoked", att)
		}
	}
	return nil
}

// credentialExists reports whether the credential that an obligation of
// attachment att of volume, for reason, was made for may still exist: the
// attachment has a cephx user. One for a credential that was replaced
// (exclude) concerns no later one: the attachment's user since is
// another. A volume without a record has no user left (DeleteVolume).
func (r *Runtime) credentialExists(volume, att, reason string) (bool, error) {
	ns, oid := recordRef(volume)
	sys, err := r.cluster.ioctx(ns)
	if err != nil {
		return false, err
	}
	defer sys.Destroy()
	rec, _, err := readRecord(sys.IOContext, oid)
	if err != nil || rec == nil || rec.Attachments[att] == nil || rec.Attachments[att].Serial == 0 {
		return false, err
	}
	a := rec.Attachments[att]
	if (reason == reasonRebind || reason == reasonIncident) && a.Binding != nil && a.Binding.State != bindingRevoking {
		return false, nil
	}
	exists, on, err := r.cluster.userOn(a.entity(att), volume)
	return exists && on, err
}

func evidenceList() string {
	s := make([]string, len(Evidences))
	for i, e := range Evidences {
		s[i] = string(e)
	}
	return strings.Join(s, ", ")
}

// FenceIncidents returns the cluster's incidents, open and the last
// acknowledged ones, oldest first.
func (r *Runtime) FenceIncidents(ctx context.Context) ([]FenceIncident, error) {
	var out []FenceIncident
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		for _, in := range tx.o.Incidents {
			out = append(out, in.public())
		}
		return nil
	})
	return out, err
}

// errAcknowledge: an acknowledgement that the record does not support.
var errAcknowledge = errors.New("refusing the acknowledgement")

// AcknowledgeIncident acknowledges the fence part of open incidents, by
// id, with the operator's note (how the exclusion was verified restored,
// and by whom). The fence must be whole again first: it reconciles each
// incident's entry, and refuses (errAcknowledge) while one that an
// obligation still needs is not listed until 2106, so
// FenceIntegrityHealthy turns True only on an acknowledgement and a
// verified reinstall together. It resolves no volume: each volume an
// incident implicates stays restricted until an operator resolves it
// (ResolveVolumeIntegrity). It returns the incidents acknowledged.
func (r *Runtime) AcknowledgeIncident(ctx context.Context, ids []string, note string) ([]FenceIncident, error) {
	if len(ids) == 0 {
		return nil, fmt.Errorf("%w: name the incidents, by id", errAcknowledge)
	}
	if strings.TrimSpace(note) == "" {
		return nil, fmt.Errorf("%w: say what was checked, and by whom (the note)", errAcknowledge)
	}
	// What is missing is added first, before the record's lock is taken.
	o, err := r.readFenceRecord()
	if err != nil {
		return nil, err
	}
	p := &pass{}
	for _, in := range o.Incidents {
		if slices.Contains(ids, in.ID) && in.Acknowledged == nil {
			p.keys = append(p.keys, in.Entry)
		}
	}
	if len(p.keys) > 0 {
		if r.settle(p); p.err != nil {
			return nil, p.err
		}
	}
	var out []FenceIncident
	err = r.store.withObligations(ctx, func(tx *obligationTx) error {
		var ins []*incidentRecord
		for _, id := range ids {
			i := slices.IndexFunc(tx.o.Incidents, func(in *incidentRecord) bool { return in.ID == id })
			if i < 0 || tx.o.Incidents[i].Acknowledged != nil {
				return fmt.Errorf("%w: incident %s is not open", errAcknowledge, id)
			}
			ins = append(ins, tx.o.Incidents[i])
		}
		listed, err := r.cluster.blocklistEntries()
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		for _, in := range ins {
			ack := &acknowledgement{At: now, Note: note}
			if e := tx.o.Entries[in.Entry]; e != nil && len(e.Refs) > 0 {
				until, ok := listed[in.Entry]
				if !ok || !untilCephLatest(until) || !e.Installed {
					state := "missing"
					if ok {
						state = "listed until " + until.UTC().Format(time.RFC3339)
					}
					return fmt.Errorf("%w: incident %s: its entry %s is %s, not until 2106: the fence is not whole again (a shorter entry is added once it lapses)", errAcknowledge, in.ID, in.Entry, state)
				}
				u := until.UTC()
				ack.Verified = &u
			}
			in.Acknowledged = ack
		}
		tx.o.trimIncidents()
		if err := tx.save(); err != nil {
			return err
		}
		for _, in := range ins {
			out = append(out, in.public())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	r.log.Warn("fence incidents acknowledged by an operator", "incidents", ids, "note", note)
	return out, nil
}

// Admin is the operator's access to the cluster's fence obligations,
// without serving a pool: it starts no auditor, reaper or import, and
// leaves the state directory alone. Close it.
type Admin struct{ r *Runtime }

// NewAdmin connects to Ceph as cfg says (ConfPath, KeyringPath, User,
// Pool, FenceRecordPool; StateDir is not used).
func NewAdmin(cfg Config) (*Admin, error) {
	if cfg.StateDir == "" {
		cfg.StateDir = os.TempDir()
	}
	if err := cfg.complete(); err != nil {
		return nil, err
	}
	c, err := dialCluster(cfg)
	if err != nil {
		return nil, err
	}
	if err := c.claimHome(cfg.FenceRecordPool); err != nil {
		c.close()
		return nil, err
	}
	return &Admin{r: &Runtime{cfg: cfg, cluster: c, store: &store{c: c, timeout: cfg.LockTimeout}, log: cfg.Log}}, nil
}

// Close disconnects.
func (a *Admin) Close() { a.r.cluster.close() }

// FenceObligations: see Runtime.FenceObligations.
func (a *Admin) FenceObligations(ctx context.Context) ([]FenceObligation, uint64, error) {
	return a.r.FenceObligations(ctx)
}

// ReleaseFence: see Runtime.ReleaseFence.
func (a *Admin) ReleaseFence(ctx context.Context, rel FenceRelease) (FenceReleased, error) {
	return a.r.ReleaseFence(ctx, rel)
}

// AuditFences: see Runtime.AuditFences.
func (a *Admin) AuditFences(ctx context.Context) ([]FenceIncident, error) {
	return a.r.AuditFences(ctx)
}

// FenceIncidents: see Runtime.FenceIncidents.
func (a *Admin) FenceIncidents(ctx context.Context) ([]FenceIncident, error) {
	return a.r.FenceIncidents(ctx)
}

// AcknowledgeIncident: see Runtime.AcknowledgeIncident.
func (a *Admin) AcknowledgeIncident(ctx context.Context, ids []string, note string) ([]FenceIncident, error) {
	return a.r.AcknowledgeIncident(ctx, ids, note)
}

// FenceIntegrity is the condition of every pool of the cluster together.
func (a *Admin) FenceIntegrity(ctx context.Context) (FenceIntegrity, error) {
	return a.r.integrity(ctx, "")
}

// ReestablishRecord: see Runtime.ReestablishRecord.
func (a *Admin) ReestablishRecord(ctx context.Context, note string) (Reestablished, error) {
	return a.r.ReestablishRecord(ctx, note)
}

// ResolveVolumeIntegrity: see Runtime.ResolveVolumeIntegrity. The volumes
// of an incident on every volume are those of a's pool's enumeration, and
// of the other pools' providers' once they looked.
func (a *Admin) ResolveVolumeIntegrity(ctx context.Context, res VolumeResolve) ([]VolumeResolution, error) {
	return a.r.ResolveVolumeIntegrity(ctx, res)
}

// VolumeRestrictions: see Runtime.VolumeRestrictions.
func (a *Admin) VolumeRestrictions(ctx context.Context) ([]VolumeRestriction, error) {
	return a.r.VolumeRestrictions(ctx)
}

// EvidenceHolderReleased is not an operator's: core's Unpublish of the
// attachment carried holder_released. The cell that held it confirmed its
// teardown: its host deleted the machine, its VolumePlugin answered
// Unstage (which retires the staging: error table, unmap), and the cell
// let the grant go only after that. Core never sets it when it let the
// grant go in the cell's place (a lost host or cell, a Fence).
const EvidenceHolderReleased Evidence = "holder-released"

// releaseHolder releases, on core's holder_released (live-migration plan
// LM5), the obligations a writer handoff left for the attachment att of
// volume, as an old writer of a migration's source (handOff): those of
// this pool's volume, holder attachment/<att>, reason WriterHandoff, and
// no other: a Fence's obligations, whatever its reason, and an
// Unpublish's own, stay for an operator's evidence. It is atomic (one
// record transaction) and idempotent (a repeat finds none). The
// attachment's user must be gone (its credentials revoked, as Unpublish
// did before): while it exists, nothing is released (logged; an operator
// releases them). It returns what it released; the release is recorded in
// the record's release history with EvidenceHolderReleased.
func (r *Runtime) releaseHolder(ctx context.Context, volume, att string) (FenceReleased, error) {
	var out FenceReleased
	holder := attachmentHolder(att)
	ok, err := r.credentialExists(volume, att, handoffReason)
	if err != nil {
		return out, err
	}
	if ok {
		r.log.Warn("not releasing a writer handoff's fence obligations on holder_released: the attachment's user exists, its credentials are not revoked",
			"volume", volume, "attachment", att)
		return out, nil
	}
	var drop []string
	err = r.store.withObligations(ctx, func(tx *obligationTx) error {
		named := map[string]bool{}
		for _, e := range tx.o.Entries {
			for id, ref := range e.Refs {
				if ref.Pool == r.cfg.Pool && ref.Volume == volume && ref.Holder == holder && ref.Reason == handoffReason {
					named[id] = true
				}
			}
		}
		if len(named) == 0 {
			return nil
		}
		out.Obligations = slices.Sorted(maps.Keys(named))
		for _, key := range slices.Sorted(maps.Keys(tx.o.Entries)) {
			e := tx.o.Entries[key]
			n := len(e.Refs)
			for id := range named {
				delete(e.Refs, id)
			}
			switch {
			case len(e.Refs) == n:
			case len(e.Refs) == 0:
				drop = append(drop, key)
			default:
				out.Kept = append(out.Kept, key)
			}
		}
		tx.o.Released = append(tx.o.Released, releaseRecord{At: time.Now().UTC(), Obligations: out.Obligations, AsOf: tx.o.Seq,
			Evidence: EvidenceHolderReleased, Note: fmt.Sprintf("holder-released by core: the Unpublish of attachment %s of volume %s", att, volume), Removed: drop})
		if len(tx.o.Released) > releaseHistory {
			tx.o.Released = tx.o.Released[len(tx.o.Released)-releaseHistory:]
		}
		// As ReleaseFence: the entries without an obligation are saved
		// first, so a crash before their removal leaves them to the
		// auditor, never an owed entry unlisted.
		return tx.save()
	})
	if err == nil {
		var kept []string
		out.Removed, kept, err = r.finishRelease(drop)
		out.Kept = append(out.Kept, kept...)
	}
	if err != nil {
		return FenceReleased{}, err
	}
	if len(out.Obligations) > 0 {
		r.log.Info("released a writer handoff's fence obligations: holder-released by core", "volume", volume, "attachment", att,
			"obligations", out.Obligations, "removed", out.Removed, "kept", out.Kept)
	}
	return out, nil
}
