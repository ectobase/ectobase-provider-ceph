// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"crypto/x509"
	"fmt"
	"slices"
	"time"

	"github.com/ceph/go-ceph/rados"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// How a holder ends. A kernel client goes on writing after its user is deleted,
// until its tickets expire, so its credential's end ends nothing. A holder ends
//   - released: the VolumePlugin of its host says, signed, that it let go
//     (eri/statement). Its users are deleted, and nothing is blocklisted;
//   - fenced: Fence cut its clients off (fence.go). Each blocklist entry is an
//     obligation, which stays until an operator releases it (ReleaseFence), or a
//     statement says that the client is gone and that Ceph answered all it had
//     sent.
//
// Unpublish, AuthorizeHost and Promote blocklist nobody. Who has a credential on
// a host needs that host's word to be released: also one whose user an incident
// deleted since (revokeUnused).
//
// A statement counts if it names every client on record: attachment.Clients, for
// which the monitors' sessions are read again first, and attachment.Excluded. A
// client is named by its address (rbdconn.ClientName). One that a failed Stage
// left, its host cannot name: if it says that no client is left, that covers
// attachment.HostClients.

// given reports whether a host was given a credential for a's binding.
func (a *attachment) given() bool { return a.Binding != nil && a.Binding.Given }

// holder is attachment att, a, of volume as a statement about it has to name it.
func (a *attachment) holder(volume, att string) statement.Holder {
	return statement.Holder{VolumeID: volume, AttachmentID: att, Epoch: a.Epoch, BindingRevision: a.Binding.Revision,
		HostName: a.Binding.HostName, HostUID: a.Binding.HostUID, Clients: mergeAddrs(a.Clients, a.Excluded), HostClients: a.HostClients}
}

// cellCA returns the CA whose certificates speak for the hosts of cell; nil, for
// none, if it is not configured.
func (r *Runtime) cellCA(cell string) *x509.CertPool {
	if r.cfg.CellCA == nil {
		r.log.Warn("no cell's CA is configured: no release statement counts", "cell", cell)
		return nil
	}
	roots, err := r.cfg.CellCA(cell)
	if err != nil {
		r.log.Warn("a cell's CA: no release statement of its hosts counts", "cell", cell, "error", err)
		return nil
	}
	return roots
}

// letGo checks that the host attachment att was given a credential for let go of
// it: its error is RELEASE_REQUIRED or RELEASE_UNSURE, and nothing has changed
// but for the clients on record. It then forgets them; the caller saves the
// record.
func (r *Runtime) letGo(ctx context.Context, l *locked, rec *record, id, att string, signed []*corev1alpha1.SignedStatement) error {
	a := rec.Attachments[att]
	if a == nil || !a.given() {
		return nil
	}
	if a.authorized() {
		ss, err := r.cluster.sessions()
		if err != nil {
			return err
		}
		if err := noteSessions(l, rec, att, ss); err != nil {
			return err
		}
	}
	st, err := statement.Judge(signed, r.cellCA(a.Binding.CellUID), time.Now(), a.holder(id, att))
	if err != nil {
		return callerOwn{err}
	}
	// An incident may have excluded some of them.
	gone := st.GetClients()
	if st.GetNoClientLeft() {
		gone = slices.Concat(gone, a.HostClients)
	}
	if err := r.releaseClients(ctx, id, att, a, gone); err != nil {
		return err
	}
	if a.couldWrite() {
		if err := r.noteDeadLocks(l.ioctx, rec, id, att, gone); err != nil {
			return err
		}
	}
	a.Clients, a.Excluded, a.HostClients, a.Networks, a.Outcome = nil, nil, nil, nil, st.GetOutcome().String()
	r.log.Info("the host let go", "volume", id, "attachment", att, "revision", a.Binding.Revision, "host", a.Binding.HostName, "hostUID", a.Binding.HostUID, "outcome", a.Outcome, "clients", gone)
	return nil
}

// noteDeadLocks notes which of the clients gone, that attachment att's host let go
// of, still own the image's exclusive lock. The kernel gives it back as it unmaps,
// but not if the plugin is killed while that request waits for Ceph. The next
// client cannot tell such an owner from one that lives: it would have to blocklist
// it, may not, and its mapping fails.
//
// The host may name any client, also one of another holder's. So nothing is noted
// while another attachment may write: the lock is that one's.
func (r *Runtime) noteDeadLocks(ioctx *rados.IOContext, rec *record, id, att string, gone []string) error {
	_, owners, err := imageLockers(ioctx)
	if err != nil {
		return err
	}
	gone = mergeAddrs(nil, gone)
	a := rec.Attachments[att]
	a.DeadLocks = nil
	for _, c := range owners {
		if uint64(c.gid) == r.cluster.self() {
			continue
		}
		addr, err := canonAddr(c.addr)
		named := err == nil && slices.Contains(gone, addr)
		switch others := rec.othersMayWrite(att); {
		case named && (others || rec.othersClient(att, addr)):
			r.log.Warn("the released host says that a client is gone which may be another attachment's: the image's exclusive lock stays with it", "volume", id, "attachment", att, "owner", c.locker, "addr", c.addr)
		case named:
			a.DeadLocks = append(a.DeadLocks, lockOwner{Locker: c.locker, Cookie: c.cookie, Addr: c.addr})
		case !others:
			r.log.Warn("the image's exclusive lock has an owner that the released host did not name: it stays, and no other host maps the volume read-write until a Fence breaks it", "volume", id, "attachment", att, "owner", c.locker, "addr", c.addr)
		}
	}
	return nil
}

// othersMayWrite reports whether an attachment other than att, neither released nor
// fenced, may have the right to write, and so the image's exclusive lock.
func (r *record) othersMayWrite(att string) bool {
	for o, a := range r.Attachments {
		if o != att && !a.Released && a.authorized() && a.couldWrite() {
			return true
		}
	}
	return false
}

// othersClient reports whether the client addr is on record for an attachment other
// than att that is not released.
func (r *record) othersClient(att, addr string) bool {
	for o, a := range r.Attachments {
		if o != att && !a.Released && slices.Contains(slices.Concat(a.Clients, a.HostClients), addr) {
			return true
		}
	}
	return false
}

// breakDeadLocks takes the image's exclusive lock from the owners in
// a.DeadLocks, and from no other: whoever took it since has another name or
// cookie. Another attachment may have the right to write by now, after a crash: a
// client on record for one keeps the lock. The attachment's users are deleted
// before, so that none of them takes it again. Nobody is blocklisted. The caller
// saves the record.
func (r *Runtime) breakDeadLocks(ioctx *rados.IOContext, rec *record, id, att string) error {
	a := rec.Attachments[att]
	if len(a.DeadLocks) == 0 {
		return nil
	}
	header, owners, err := imageLockers(ioctx)
	if err != nil {
		return err
	}
	for _, c := range owners {
		if !slices.Contains(a.DeadLocks, lockOwner{Locker: c.locker, Cookie: c.cookie, Addr: c.addr}) {
			continue
		}
		if addr, err := canonAddr(c.addr); err != nil || rec.othersClient(att, addr) {
			r.log.Warn("the image's exclusive lock stays: its owner is on record for another attachment", "volume", id, "attachment", att, "owner", c.locker, "addr", c.addr)
			continue
		}
		if err := breakLock(ioctx, header, c); err != nil {
			return err
		}
		r.log.Info("broke the exclusive lock of a client that its host let go of", "volume", id, "attachment", att, "owner", c.locker, "addr", c.addr)
	}
	a.DeadLocks = nil
	return nil
}

// late takes statements about attachment att, which was fenced or released
// before: it ends the obligations of the clients they say are gone, and notes
// what they say of its writes. The caller saves the record.
func (r *Runtime) late(ctx context.Context, rec *record, id, att string, signed []*corev1alpha1.SignedStatement) error {
	a := rec.Attachments[att]
	if a == nil || !a.given() || len(signed) == 0 {
		return nil
	}
	outcome, gone := statement.Late(signed, r.cellCA(a.Binding.CellUID), time.Now(), a.holder(id, att))
	// Nothing takes back that every write is in the volume.
	if had := a.outcome(); outcome != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED &&
		had != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED && had != corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED {
		a.Outcome = outcome.String()
	}
	if err := r.releaseClients(ctx, id, att, a, gone); err != nil {
		return err
	}
	if a.UserKept && (outcome == corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED || outcome == corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED) {
		// It had no client on record, or an operator released the last.
		return r.dropKept(id, att, a)
	}
	return nil
}

// dropKept deletes the user that a Fence kept for attachment att's host.
func (r *Runtime) dropKept(id, att string, a *attachment) error {
	if err := r.deleteUsers(id, att, a); err != nil {
		return err
	}
	a.UserKept = false
	return nil
}

// outcome is what a's host said when it let go.
func (a *attachment) outcome() corev1alpha1.ReleaseOutcome {
	if a == nil {
		return corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED
	}
	return corev1alpha1.ReleaseOutcome(corev1alpha1.ReleaseOutcome_value[a.Outcome])
}

// said notes in the volume's subject how attachment att of volume id ended, if it
// is one of the last writers: its Outcome is of its binding, or of an earlier one,
// which the subject tells apart.
func (r *record) said(id, att string) error {
	a := r.Attachments[att]
	if a == nil || a.Binding == nil {
		return nil
	}
	rc, err := r.subject(id)
	if err != nil {
		return err
	}
	rc.Said(att, a.Binding.Revision, a.outcome())
	r.setSubject(rc)
	return nil
}

// EvidenceHostStatement is not an operator's: the host's plugin signed that the
// client is gone, and that Ceph answered every request it had sent.
const EvidenceHostStatement Evidence = "host-statement"

// releaseClients releases the obligations of attachment att, a, of volume id for
// the clients gone, and no other: not another holder's for the same client, nor
// one for the whole host. The attachment's users are deleted first, so that no
// entry goes while one can log in. What a crash leaves, the repeated call finds
// again; an entry without an obligation is the auditor's.
func (r *Runtime) releaseClients(ctx context.Context, id, att string, a *attachment, gone []string) error {
	keys := map[string]bool{}
	for _, c := range gone {
		if key, err := entryKey(false, c); err == nil {
			keys[key] = true
		}
	}
	if len(keys) == 0 {
		return nil
	}
	theirs := func(o *obligations) []string {
		var ids []string
		for key := range keys {
			e := o.Entries[key]
			if e == nil || e.Range {
				continue
			}
			for ref := range e.Refs {
				if f := e.Refs[ref]; f.Pool == r.cfg.Pool && f.Volume == id && f.Holder == attachmentHolder(att) {
					ids = append(ids, ref)
				}
			}
		}
		slices.Sort(ids)
		return ids
	}
	// Most releases find none: no lock of the record that every cell shares.
	o, err := r.readFenceRecord()
	if err != nil {
		return err
	}
	if len(theirs(o)) == 0 {
		return nil
	}
	if err := r.dropKept(id, att, a); err != nil {
		return err
	}
	var ids, drop []string
	if err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		if ids = theirs(tx.o); len(ids) == 0 {
			return nil
		}
		drop, _ = tx.o.release(releaseRecord{At: time.Now().UTC(), Obligations: ids, AsOf: tx.o.Seq, Evidence: EvidenceHostStatement,
			Note: fmt.Sprintf("host %s (%s) said that the clients of attachment %s of volume %s are gone", a.Binding.HostName, a.Binding.HostUID, att, id)})
		return tx.save()
	}); err != nil {
		return err
	}
	removed, kept, err := r.finishRelease(drop)
	if err != nil {
		return err
	}
	r.log.Info("released fence obligations on the host's word", "volume", id, "attachment", att, "obligations", ids, "removed", removed, "kept", kept)
	return nil
}

// fencesInEffect refuses while an attachment that match selects is fenced on
// record, but the exclusion of its host is not proved (HostPending): the Fence
// did not answer OK, and a client of it may write. Nobody gets write access
// next to it, and it is not released: the Fence repeated proves the exclusion,
// or an operator vouches for it.
func (r *record) fencesInEffect(id string, match func(att string, a *attachment) bool) error {
	for att, a := range r.Attachments {
		if a.HostPending && match(att, a) {
			return callerOwn{status.Errorf(codes.Unavailable, "volume %s is fenced, but the exclusion of a lost host is not established yet (%s): repeat the Fence", id, eristatus.ReasonHostAddressesRequired)}
		}
	}
	return nil
}

// targetWaits reports whether a live migration waits for its Promote. Its guest
// is stopped, so whatever can come after the Promote does.
func (r *record) targetWaits() bool {
	if r.Tracker == nil {
		return false
	}
	for att, h := range r.Tracker.Holders {
		if a := r.Attachments[att]; a != nil && !a.Promoted && a.Mode == subject.MigrationTarget && h.Mode == subject.MigrationTarget && h.Epoch > r.Tracker.FencedUpTo {
			return true
		}
	}
	return false
}

// tidy is what a release leaves to do once nobody waits for it: the users of the
// released attachments are deleted, a dead client's lock is broken, and the
// snapshots a holder made are removed. It saves the record.
func (r *Runtime) tidy(ctx context.Context, l *locked, id string) error {
	rec, changed := l.rec, false
	for att, a := range rec.Attachments {
		if !a.Released || !a.unfinished() {
			continue
		}
		if a.UsersLeft {
			if err := r.deleteUsers(id, att, a); err != nil {
				return err
			}
		}
		if err := r.breakDeadLocks(l.ioctx, rec, id, att); err != nil {
			return err
		}
		a.UsersLeft, changed = false, true
	}
	if changed {
		if err := l.save(rec); err != nil {
			return err
		}
	}
	if rec.Phase == phaseReady {
		r.reapImage(ctx, id, func() (string, error) { return imageID(l.ioctx) })
	}
	return nil
}

// tidyLater runs tidy after the call that asks for it has answered. One that
// fails, or that dies with the provider, is the reaper's (reapAll).
func (r *Runtime) tidyLater(id string) {
	ctx, end, ok := r.calls.enter(context.Background())
	if !ok {
		return
	}
	go func() {
		defer end()
		if err := r.tidyVolume(ctx, id); err != nil && ctx.Err() == nil {
			r.recoverFrom(err)
			r.log.Warn("deleting the users of released attachments; the reaper tries again", "volume", id, "error", err)
		}
	}()
}

func (r *Runtime) tidyVolume(ctx context.Context, id string) error {
	return r.store.withLock(ctx, id, func(l *locked) error {
		if l.rec == nil || l.rec.targetWaits() {
			return nil
		}
		return r.tidy(ctx, l, id)
	})
}

// unfinished reports whether a's release left tidy a user, or a lock.
func (a *attachment) unfinished() bool { return a != nil && (a.UsersLeft || len(a.DeadLocks) > 0) }

// unfinished reports whether tidy has something to do.
func (r *record) unfinished() bool {
	for _, a := range r.Attachments {
		if a.Released && a.unfinished() {
			return true
		}
	}
	return false
}

// deleteUsers deletes the cephx users of attachment att, 1 to a.Serial, whose
// caps are on volume ns: a released attachment's id may since have been
// published on another volume. It blocklists nobody: it is for a user whose host
// let go of it, or whose key nobody has.
func (r *Runtime) deleteUsers(ns, att string, a *attachment) error {
	for s := int64(1); s <= a.Serial; s++ {
		entity := "client." + rbdconn.User(att, s)
		exists, on, err := r.cluster.userOn(entity, ns)
		if err != nil {
			return err
		}
		if !exists || !on {
			continue
		}
		if err := r.cluster.deleteUser(entity); err != nil {
			return err
		}
		if err := faults.Hit("rbdruntime.release.deleted"); err != nil {
			return err
		}
	}
	return nil
}
