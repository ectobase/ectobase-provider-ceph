// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Evidence is what an operator verified before releasing a fence
// obligation: that the fenced client can no longer write, for good. Its
// user deleted, its Host object deleted, its Host's Lease expired, the
// time passed or the Host Ready again prove none of that, and are no
// evidence.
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

// FenceObligation is one standing fence obligation.
type FenceObligation struct {
	// ID is volume/holder.
	ID     string
	Volume string
	// Holder is attachment/<id>, client/<gid> or host/<ip>.
	Holder string
	Reason string
	Since  time.Time
	// Entries are its blocklist entries ("addr ip:port/nonce", "range
	// ip/bits"); Shared those also owed to another obligation.
	Entries, Shared []string
	// Installed: every entry was seen listed, never to expire.
	Installed bool
	// Incidents counts the incidents found on its entries.
	Incidents int
}

// FenceObligations returns every standing fence obligation, by id.
func (r *Runtime) FenceObligations(ctx context.Context) ([]FenceObligation, error) {
	byID := map[string]*FenceObligation{}
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		for key, e := range tx.o.Entries {
			for id, ref := range e.Refs {
				o := byID[id]
				if o == nil {
					o = &FenceObligation{ID: id, Volume: ref.Volume, Holder: ref.Holder, Reason: ref.Reason, Since: ref.Since, Installed: true}
					byID[id] = o
				}
				o.Entries = append(o.Entries, key)
				if len(e.Refs) > 1 {
					o.Shared = append(o.Shared, key)
				}
				o.Installed = o.Installed && e.Installed
				o.Incidents += len(e.Incidents)
				if ref.Since.Before(o.Since) {
					o.Since = ref.Since
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var out []FenceObligation
	for _, id := range slices.Sorted(maps.Keys(byID)) {
		o := byID[id]
		slices.Sort(o.Entries)
		slices.Sort(o.Shared)
		out = append(out, *o)
	}
	return out, nil
}

// FenceRelease is an operator's release of fence obligations.
type FenceRelease struct {
	// Volume's obligations are released: those of Holders, or every one.
	Volume  string
	Holders []string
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

// errRelease: a release that the evidence does not support.
var errRelease = errors.New("refusing the release")

// ReleaseFence releases fence obligations on evidence (FenceRelease), and
// removes every blocklist entry no other obligation needs. It refuses
// (errRelease) without a known Evidence, without a note, an evidence that
// does not fit an obligation (unmapped is an attachment's), and an
// attachment's obligation while its user exists: its credentials are not
// revoked. Nothing else releases an obligation: not Unfence, an
// Unpublish, a DeleteVolume, nor time.
func (r *Runtime) ReleaseFence(ctx context.Context, rel FenceRelease) (FenceReleased, error) {
	var out FenceReleased
	if !slices.Contains(Evidences, rel.Evidence) {
		return out, fmt.Errorf("%w: evidence %q: want one of %s", errRelease, rel.Evidence, evidenceList())
	}
	if strings.TrimSpace(rel.Note) == "" {
		return out, fmt.Errorf("%w: say what was verified, and by whom (the note)", errRelease)
	}
	if rel.Volume == "" {
		return out, fmt.Errorf("%w: name the volume", errRelease)
	}
	var drop []string
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		match := map[string]*fenceRef{}
		for _, e := range tx.o.Entries {
			for id, ref := range e.Refs {
				if ref.Volume == rel.Volume && (len(rel.Holders) == 0 || slices.Contains(rel.Holders, ref.Holder)) {
					match[id] = ref
				}
			}
		}
		if len(match) == 0 {
			return fmt.Errorf("%w: volume %s has no fence obligation of %v", errRelease, rel.Volume, rel.Holders)
		}
		for _, id := range slices.Sorted(maps.Keys(match)) {
			if err := r.releasable(match[id], rel.Evidence); err != nil {
				return fmt.Errorf("%w: %s: %w", errRelease, id, err)
			}
		}
		out.Obligations = slices.Sorted(maps.Keys(match))
		for _, key := range slices.Sorted(maps.Keys(tx.o.Entries)) {
			e := tx.o.Entries[key]
			n := len(e.Refs)
			for id := range match {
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
		tx.o.Released = append(tx.o.Released, releaseRecord{At: time.Now().UTC(), Obligations: out.Obligations, Evidence: rel.Evidence, Note: rel.Note, Removed: drop})
		if len(tx.o.Released) > releaseHistory {
			tx.o.Released = tx.o.Released[len(tx.o.Released)-releaseHistory:]
		}
		// The entries without a reference are saved first: a crash before
		// they are removed leaves them to the auditor, never an entry
		// whose obligation stands unlisted.
		if err := tx.save(); err != nil {
			return err
		}
		if _, err := r.reconcileEntries(tx, drop); err != nil {
			return err
		}
		out.Removed = drop
		return nil
	})
	if err != nil {
		return FenceReleased{}, err
	}
	r.log.Warn("released fence obligations on an operator's evidence", "obligations", out.Obligations, "evidence", rel.Evidence, "note", rel.Note, "removed", out.Removed, "kept", out.Kept)
	return out, nil
}

// releasable checks that evidence fits the obligation ref.
func (r *Runtime) releasable(ref *fenceRef, evidence Evidence) error {
	att, isAttachment := strings.CutPrefix(ref.Holder, "attachment/")
	if evidence == EvidenceUnmapped && !isAttachment {
		return fmt.Errorf("evidence %s is an attachment's; %s needs %s or %s", evidence, ref.Holder, EvidenceRebooted, EvidencePhysicallyFenced)
	}
	if isAttachment && evidence != EvidencePhysicallyFenced {
		ok, err := r.cluster.entityExists("client." + rbdconn.User(att))
		if err != nil {
			return err
		}
		if ok {
			return fmt.Errorf("the attachment's user client.%s exists: its credentials are not revoked", rbdconn.User(att))
		}
	}
	return nil
}

func evidenceList() string {
	s := make([]string, len(Evidences))
	for i, e := range Evidences {
		s[i] = string(e)
	}
	return strings.Join(s, ", ")
}

// Admin is the operator's access to a pool's fence obligations, without
// serving it: it starts no auditor, reaper or import, and leaves the
// state directory alone. Close it.
type Admin struct{ r *Runtime }

// NewAdmin connects to Ceph as cfg says (ConfPath, KeyringPath, User,
// Pool; StateDir is not used).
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
	return &Admin{r: &Runtime{cfg: cfg, cluster: c, store: &store{c: c, timeout: cfg.LockTimeout}, log: cfg.Log}}, nil
}

// Close disconnects.
func (a *Admin) Close() { a.r.cluster.close() }

// FenceObligations: see Runtime.FenceObligations.
func (a *Admin) FenceObligations(ctx context.Context) ([]FenceObligation, error) {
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
