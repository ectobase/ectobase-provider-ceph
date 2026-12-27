// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

const (
	// systemNamespace is the RADOS namespace, in the pool, of the volumes'
	// records: the provider's alone. An attachment's caps name its volume's
	// namespace only, so no tenant key reaches a record or its lock. It is no
	// valid volume id (those start with a letter or a digit), so no volume's
	// namespace is ever this one, nor purged as one.
	systemNamespace = "_ectobase-system"
	// recordPrefix names a volume's record object: recordPrefix + id.
	recordPrefix = "volume."
	// lockName is the cls_lock on a record object.
	lockName = "ectobase.record"
	// lockDuration bounds how long a crashed holder blocks the record.
	lockDuration = 30 * time.Second
	// lockRetry is how often a busy lock is tried again.
	lockRetry = 50 * time.Millisecond
	// recordVersion is the record format.
	recordVersion = 4
)

// phase is a volume's import, or deletion, state.
type phase string

const (
	// phaseUnborn: the volume was not created yet (locked.unborn).
	phaseUnborn       phase = "UNBORN"
	phaseProvisioning phase = "PROVISIONING"
	phaseReady        phase = "READY"
	phaseFailed       phase = "FAILED"
	// phaseDeleting: a DeleteVolume revoked every key and purges the
	// namespace, perhaps over several calls; the last drops the record.
	phaseDeleting phase = "DELETING"
)

// record is a volume's persistent state.
type record struct {
	Version int `json:"version"`
	// Requested is the size of the first CreateVolume: the volume's size
	// identity. Size is the current size.
	Requested int64 `json:"requested"`
	Size      int64 `json:"size"`
	// Source is the source's identity; nil for a volume without one.
	Source *sourceID `json:"source,omitempty"`
	Phase  phase     `json:"phase"`
	// Message explains Phase; Reason is the ERI reason of a FAILED volume.
	// Neither ever contains a credential.
	Message string `json:"message,omitempty"`
	Reason  string `json:"reason,omitempty"`
	// ImportAttempts counts the imports started; an import writes its
	// outcome only while it is the latest attempt.
	ImportAttempts int `json:"importAttempts,omitempty"`
	// FailedAttempts counts the attempts that failed transiently; at
	// Config.MaxImportAttempts the volume FAILS. An attempt cut short by
	// a restart or a delete does not count.
	FailedAttempts int `json:"failedAttempts,omitempty"`
	// RetryAfter is when the next attempt may start, after a failed one.
	RetryAfter *time.Time `json:"retryAfter,omitempty"`
	// Resolved is the manifest (or index) digest the source's reference
	// resolved to in the first attempt, when the source pins none: a later
	// attempt imports it, not what the tag names by then.
	Resolved string `json:"resolved,omitempty"`
	// Tracker is the ERI subject state of the volume: its epochs, holders and
	// last delegation. It is written with the rest of the record, so in one
	// conditional write. A provider older than delegation refuses the state of
	// a volume that was ever delegated (subject.SubjectState.Version).
	Tracker *subject.SubjectState `json:"tracker,omitempty"`
	// Attachments are the published attachments by id, and the released ones that
	// still decide something (compact).
	Attachments map[string]*attachment `json:"attachments,omitempty"`

	// StaleHosts are the host incarnations ("cell/UID") that a newer binding
	// of an attachment replaced by a later one of the same name and cell
	// (binding.go). They are a cell's: another cell cannot make one stale.
	StaleHosts []string `json:"staleHosts,omitempty"`
}

// sourceID is a source's identity: its reference and digest, never its
// credentials.
type sourceID struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest,omitempty"`
}

func (a *sourceID) equal(b *sourceID) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// attachment is one Publish: what a repeat must match, whether it was
// released, and the host binding it is authorized for.
type attachment struct {
	Epoch    int64        `json:"epoch"`
	Mode     subject.Mode `json:"mode"`
	ReadOnly bool         `json:"readOnly,omitempty"`
	Released bool         `json:"released,omitempty"`
	// Promoted: a read-write MIGRATION_TARGET whose Promote is done: its
	// user has read-write caps; until then, read-only.
	Promoted bool `json:"promoted,omitempty"`
	// UpgradeBegun: a Promote may have given the target's user read-write
	// caps; saved before it does, and never taken back (Promote).
	UpgradeBegun bool `json:"upgradeBegun,omitempty"`
	// RaisePending: a call may still give the attachment's user more caps, however
	// late: it saved this before, and did not come back to say that it is done.
	// Nobody else clears it for this user (Serial).
	RaisePending bool `json:"raisePending,omitempty"`
	// UserKept: a Fence left the attachment its user, with rbdconn.ExcludedCaps.
	UserKept bool `json:"userKept,omitempty"`
	// Binding is the newest host binding, nil before the first
	// AuthorizeHost (binding.go).
	Binding *binding `json:"binding,omitempty"`
	// Hosts are the last incarnation (UID) of each host the attachment was
	// bound to, by cell UID and host name ("cell/host").
	Hosts map[string]string `json:"hosts,omitempty"`
	// Serial numbers the attachment's last cephx user (rbdconn.User);
	// 0: it never had one. It is saved before that user is made.
	Serial int64 `json:"serial,omitempty"`
	// Addresses are those that the credentials given for the binding came with, the
	// present one last: whoever ends the attachment without its host's clean word
	// blocks them all. They stay on record after that.
	Addresses []netip.Addr `json:"addresses,omitempty"`
	// Cut: the clients at all of Addresses are cut off (Runtime.cut), or an operator
	// forced the end of their Fence before that (Unfence): no Fence blocks them any more.
	Cut bool `json:"cut,omitempty"`
	// Clients are the client instances (rbdconn.ClientName) seen with a session
	// of the attachment's user (noteSessions), until its host let go of them.
	Clients []string `json:"clients,omitempty"`
	// HostClients are those that had a monitor session of the user given to the
	// binding's host, and stated its address (saw): the ones that the host's word "no
	// client is left" covers.
	HostClients []string `json:"hostClients,omitempty"`
	// Outcome is what the last host that was given a credential said when it let
	// go, a core.ReleaseOutcome's name, for the answer of Unpublish: Tracker keeps
	// the last two writers' only (record.said). It is emptied before another host
	// gets a credential.
	Outcome string `json:"outcome,omitempty"`
	// Over: it was released because its clients were cut off (unsure), not by the
	// clean word of that host (letGo).
	Over bool `json:"over,omitempty"`
	// UsersLeft: the attachment is released, and its users are not deleted yet
	// (tidy).
	UsersLeft bool `json:"usersLeft,omitempty"`
	// DeadLocks are the owners of the image's exclusive lock that the host said are
	// gone, until the lock is broken (breakDeadLocks).
	DeadLocks []lockOwner `json:"deadLocks,omitempty"`
}

// lockOwner is an owner of an image's exclusive lock: its client instance
// (client.<gid>) and address, and the lock's cookie.
type lockOwner struct {
	Locker string `json:"locker"`
	Cookie string `json:"cookie"`
	Addr   string `json:"addr"`
}

// entity is the cephx entity of attachment a, whose id is att.
func (a *attachment) entity(att string) string { return "client." + rbdconn.User(att, a.Serial) }

// owned reports whether cephx entity is one of the users 1 to Serial of a,
// whose id is att: not one that a later call made.
func (a *attachment) owned(att, entity string) bool {
	for s := a.Serial; s > 0; s-- {
		if entity == "client."+rbdconn.User(att, s) {
			return true
		}
	}
	return false
}

// couldWrite reports whether a credential of a may ever have had read-write
// caps: UpgradeBegun is saved before a migration target's caps are upgraded, so
// a Promote that died in between counts.
func (a *attachment) couldWrite() bool {
	return !a.ReadOnly && (a.Mode == subject.Active || a.Promoted || a.UpgradeBegun)
}

// authorized reports whether a credential a's attachment was given may
// still work.
func (a *attachment) authorized() bool { return a.Binding != nil && a.Binding.State != bindingRevoked }

// saw puts the clients addrs on record, which have a monitor session of a's
// current user. If that was given to a host, it is the binding's: a newer binding
// is not given one before it has a user of its own.
func (a *attachment) saw(addrs []string) {
	a.Clients = mergeAddrs(a.Clients, addrs)
	if !a.given() {
		return
	}
	a.HostClients = mergeAddrs(a.HostClients, slices.DeleteFunc(slices.Clone(addrs), func(c string) bool {
		ip, err := addrIP(c)
		return err != nil || !slices.Contains(a.Addresses, ip)
	}))
}

// forgetClients forgets who the clients of a are, and their addresses. Its host let
// go of them, or they are cut off, and the blocks are on the cluster's fence record.
func (a *attachment) forgetClients() {
	a.Clients, a.HostClients, a.Addresses, a.Cut = nil, nil, nil, false
}

// readOnlyCaps reports whether a's user gets read-only caps: a read-only
// attachment's, and a read-write migration target's until its Promote.
func (a *attachment) readOnlyCaps() bool {
	return a.ReadOnly || (a.Mode == subject.MigrationTarget && !a.Promoted)
}

// neverRaised reports whether a is a migration target whose user only ever had a
// reader's caps, and that no call may still give more. Only a Promote does, and it
// saves UpgradeBegun first. RaisePending alone does not count: it is then an
// AuthorizeHost's that died while it changed the addresses, and that gives a
// target a reader's caps too (reissue).
func (a *attachment) neverRaised() bool {
	return a != nil && a.Mode == subject.MigrationTarget && !a.Promoted && !a.UpgradeBegun
}

// writers are the attachments with a client that may write to the volume: one that has, or
// had, a user with write access, and was neither released nor cut off.
func (r *record) writers() []string {
	atts := slices.DeleteFunc(slices.Sorted(maps.Keys(r.Attachments)), func(att string) bool {
		a := r.Attachments[att]
		return a.Released || !a.couldWrite()
	})
	return r.uncut(atts)
}

// halfPromoted are the migration targets that a Promote began to give write access,
// and did not finish with. Their clients may write, but the volume's subject takes them
// for targets that never could: no epoch of it keeps anybody else from writing beside
// one. Those that are released or cut off do not count.
func (r *record) halfPromoted() []string {
	var atts []string
	for att, a := range r.Attachments {
		if a.Mode == subject.MigrationTarget && a.UpgradeBegun && !a.Promoted && !a.Released && !a.Cut {
			atts = append(atts, att)
		}
	}
	slices.Sort(atts)
	return atts
}

// raisedBeside refuses with RELEASE_REQUIRED that attachment att gets write access
// while another one is half promoted. Only AuthorizeHost can meet one: the subject has
// one migration target at a time, so a Promote is of the half promoted one itself.
func (r *record) raisedBeside(att string) error {
	for _, o := range r.halfPromoted() {
		if o != att {
			return eristatus.ReleaseRequired("migration target %s at epoch %d may write since a Promote that did not finish, and is neither released nor fenced", o, r.Attachments[o].Epoch)
		}
	}
	return nil
}

// raisedUnder are the half promoted targets of the prepared delegation in st, once it
// has ended: the call that ends it cuts them off. Nobody else would, as their epochs
// lie above a Fence that ends it by its base epoch.
func (r *record) raisedUnder(st *subject.SubjectState) []string {
	if st == nil || st.Prepared == nil || !st.Prepared.Ended {
		return nil
	}
	return slices.DeleteFunc(r.halfPromoted(), func(att string) bool {
		return !strings.HasPrefix(att, st.Prepared.BaseAttachmentID+".")
	})
}

// release marks attachment att, which the volume's subject released: what is left to do for
// it is tidy's. The user of one that a Fence kept is for the host, which was not heard yet.
func (r *record) release(att string) {
	if a := r.Attachments[att]; a != nil && !a.Released {
		a.Released, a.UsersLeft = true, a.Serial > 0 && !a.UserKept
	}
}

// subject returns volume id's epochs, holders and delegation, which judge every
// request before it has an effect.
func (r *record) subject(id string) (*subject.Record, error) {
	rc, err := subject.LoadWriterRecord(id, r.Tracker)
	if err != nil {
		return nil, fmt.Errorf("volume %s's subject state: %w", id, err)
	}
	return rc, nil
}

// setSubject puts rc's state in the record, and reports whether it changed.
func (r *record) setSubject(rc *subject.Record) bool {
	before := r.Tracker
	r.Tracker = rc.State()
	return !reflect.DeepEqual(before, r.Tracker)
}

// errNoVolume: the volume's namespace does not exist.
var errNoVolume = errors.New("no such volume")

// store reads and writes volume records under their locks.
type store struct {
	c       *cluster
	timeout time.Duration
	// duration is the cls_lock's duration; 0 is lockDuration.
	duration time.Duration
}

// locked is a volume's record, read under the lock.
//
// The lock keeps other calls out while this one runs; the record's object
// version makes that safe even if the lock is lost (a crashed renewal, a
// broken lock): every write asserts the version this call read or last
// wrote, so a write by anyone in between fails it instead of being
// overwritten.
type locked struct {
	// ioctx is on the volume's namespace, for its image.
	ioctx *rados.IOContext
	// sys and oid are the record object: sys is on systemNamespace.
	sys *rados.IOContext
	oid string
	// rec is nil when the volume has no record. unborn is then what an Unpublish
	// recorded for a volume that was never created here: its tombstones, which
	// CreateVolume takes over.
	rec, unborn *record
	dropped     bool

	// mu orders writes and lock renewals; ver is the object version this
	// call last read or wrote (renewing the lock writes the object too).
	mu  sync.Mutex
	ver uint64
}

// errRecordChanged: the record changed since this call read it, i.e. the
// call lost its lock. The caller retries.
var errRecordChanged = status.Error(codes.Unavailable, "the volume record changed while this call held its lock (the lock was lost); retry")

// save writes rec as the volume's record, if the record is still the one
// this call read or last wrote.
func (l *locked) save(rec *record) error {
	rec.Version = recordVersion
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := l.operate("writing the volume record", func(op *rados.WriteOp) { op.WriteFull(b) }); err != nil {
		return err
	}
	l.rec = rec
	return nil
}

// held fails as save does if another call had the lock since, and changes nothing.
func (l *locked) held() error {
	return l.operate("checking the volume's lock", func(op *rados.WriteOp) { op.Create(rados.CreateIdempotent) })
}

// drop deletes the record, under the same condition as save; the lock goes
// with it.
func (l *locked) drop() error {
	err := l.operate("deleting the volume record", func(op *rados.WriteOp) { op.Remove() })
	if err != nil && !errors.Is(err, rados.ErrNotFound) {
		return err
	}
	l.dropped, l.rec = true, nil
	return nil
}

// operate runs one write on the record object, asserting its version. Ceph checks and
// writes in one step, and taking the lock is a write too: a call that lost the lock to
// another one changes nothing.
func (l *locked) operate(what string, add func(*rados.WriteOp)) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	op := rados.CreateWriteOp()
	defer op.Release()
	op.AssertVersion(l.ver)
	add(op)
	if err := op.Operate(l.sys, l.oid, rados.OperationNoFlag); err != nil {
		if e := errno(err); e == int(syscall.ERANGE) || e == int(syscall.EOVERFLOW) {
			return errRecordChanged
		}
		return fmt.Errorf("%s: %w", what, err)
	}
	v, err := l.sys.GetLastVersion()
	if err != nil {
		return err
	}
	l.ver = v
	return nil
}

// renew extends the lock, only if this call still holds it, and records
// the version the renewal wrote. A lost lock is left to the next write's
// version check.
func (l *locked) renew(ioctx *rados.IOContext, cookie string, duration time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	flags := byte(lockFlagMustRenew)
	ret, err := ioctx.LockExclusive(l.oid, lockName, cookie, lockDesc, duration, &flags)
	if err != nil || ret != 0 {
		return
	}
	if v, err := ioctx.GetLastVersion(); err == nil {
		l.ver = v
	}
}

// lockFlagMustRenew is LIBRADOS_LOCK_FLAG_MUST_RENEW: renew a lock this
// cookie holds, and fail if it does not hold it (any more).
const lockFlagMustRenew = 1 << 1

const lockDesc = "ectobase volume record"

// withLock runs fn with volume id's record under the record's lock, which
// it renews while fn runs. Without the volume's namespace it returns
// errNoVolume and does not call fn. A lock that stays busy past the store's
// timeout is Unavailable.
func (s *store) withLock(ctx context.Context, id string, fn func(*locked) error) error {
	ok, err := s.c.namespaceExists(id)
	if err != nil {
		return err
	}
	if !ok {
		return errNoVolume
	}
	return s.withRecordLock(ctx, id, fn)
}

// withRecordLock is withLock whether or not the volume's namespace exists:
// DeleteVolume drops a record whose namespace a purge emptied.
func (s *store) withRecordLock(ctx context.Context, id string, fn func(*locked) error) error {
	ioctx, err := s.c.ioctx(id)
	if err != nil {
		return err
	}
	defer ioctx.Destroy()
	sys, err := s.c.ioctx(systemNamespace)
	if err != nil {
		return err
	}
	defer sys.Destroy()
	_, oid := recordRef(id)
	duration := s.duration
	if duration <= 0 {
		duration = lockDuration
	}
	cookie := newCookie()
	if err := s.lock(ctx, sys.IOContext, oid, cookie, duration); err != nil {
		return err
	}
	l := &locked{ioctx: ioctx.IOContext, sys: sys.IOContext, oid: oid}
	defer func() {
		if !l.dropped {
			_, _ = sys.Unlock(oid, lockName, cookie)
		}
	}()
	if l.rec, l.ver, err = readRecord(sys.IOContext, oid); err != nil {
		return err
	}
	if l.rec != nil && l.rec.Phase == phaseUnborn {
		l.rec, l.unborn = nil, l.rec
	}
	stop, err := s.keepRenewing(l, cookie, duration, func() (*ioContext, error) { return s.c.ioctx(systemNamespace) })
	if err != nil {
		return err
	}
	defer stop()
	return fn(l)
}

// keepRenewing renews l's lock every third of its duration, on an I/O
// context of its own (open), until stop.
func (s *store) keepRenewing(l *locked, cookie string, duration time.Duration, open func() (*ioContext, error)) (stop func(), err error) {
	ioctx, err := open()
	if err != nil {
		return nil, err
	}
	done, exited := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(exited)
		t := time.NewTicker(duration / 3)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				l.renew(ioctx.IOContext, cookie, duration)
			}
		}
	}()
	return func() {
		close(done)
		<-exited
		ioctx.Destroy()
	}, nil
}

func (s *store) lock(ctx context.Context, ioctx *rados.IOContext, oid, cookie string, duration time.Duration) error {
	return s.waitLock(ctx, func() (int, error) {
		return ioctx.LockExclusive(oid, lockName, cookie, lockDesc, duration, nil)
	})
}

// waitLock tries to take a lock until it is free.
func (s *store) waitLock(ctx context.Context, take func() (int, error)) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for {
		// 0: taken. -EBUSY: another cookie holds it (go-ceph returns it with
		// a nil error). Taking it creates the object if needed.
		ret, err := take()
		if err != nil {
			return fmt.Errorf("locking the volume record: %w", err)
		}
		if ret == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return status.Errorf(codes.Unavailable, "the volume record is locked by another call: %v", ctx.Err())
		case <-time.After(lockRetry):
		}
	}
}

// readObject reads object oid whole, and its version, in one operation: not every
// reader has the object's lock, and a write that made it longer between two would
// leave the reader with the start of it.
func readObject(ioctx *rados.IOContext, oid string) ([]byte, uint64, error) {
	for size := 64 << 10; ; size *= 4 {
		buf := make([]byte, size)
		n, err := ioctx.Read(oid, buf, 0)
		if err != nil {
			return nil, 0, err
		}
		if n == size { // There may be more.
			continue
		}
		// Also of an empty object.
		ver, err := ioctx.GetLastVersion()
		return buf[:n], ver, err
	}
}

// readRecord reads the record object oid and its version; an empty or
// missing object is no record.
func readRecord(ioctx *rados.IOContext, oid string) (*record, uint64, error) {
	b, ver, err := readObject(ioctx, oid)
	if errors.Is(err, rados.ErrNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("reading the volume record: %w", err)
	}
	if len(b) == 0 {
		return nil, ver, nil
	}
	var rec record
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, 0, fmt.Errorf("decoding the volume record: %w", err)
	}
	if rec.Version != recordVersion {
		return nil, 0, fmt.Errorf("volume record version %d, want %d", rec.Version, recordVersion)
	}
	// Not every call that saves the record judges its subject first (ExpandVolume,
	// tidy): one of an older provider would drop what it does not know.
	if t := rec.Tracker; t != nil && t.Version > subject.SubjectStateVersion {
		return nil, 0, fmt.Errorf("the volume's subject state has version %d, newer than %d, the newest this provider reads", t.Version, subject.SubjectStateVersion)
	}
	return &rec, ver, nil
}

func newCookie() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// recordRef is where volume id's record lives: its namespace and object.
func recordRef(id string) (ns, oid string) { return systemNamespace, recordPrefix + id }
