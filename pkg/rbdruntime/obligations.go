// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"
)

// Fence obligations. A kernel client (krbd) has no blocklist latch: once
// its OSD blocklist entry expires or is removed, a fenced krbd client
// writes again, even after its user was deleted and while another client
// holds the image's exclusive lock. So every entry that cuts off an
// attachment's client, or a lost host, is added with the latest expiry
// Ceph represents (2106-02-07T06:28:15Z, cephLatest), and stays until an
// operator releases it on evidence that the client can no longer write
// (ReleaseFence). Each entry is owed by one or more fence obligations,
// recorded durably before the entry is added, in the cluster's one fence
// record (home.go): every VolumePool's provider on the cluster shares it,
// as they share the blocklist. Each obligation has an immutable id; the
// entry goes only with the release of its last obligation.
//
// The provider never removes an entry an obligation still needs: Ceph
// keeps a listed entry's first expiry on a second add, so a shorter entry
// cannot be lengthened in place, and removing it to add it again would
// leave the fenced client unfenced for an OSD map epoch. A shorter entry
// is left in force, and added again only once it has lapsed. An auditor
// checks every entry against the OSD map at startup and periodically: one
// gone, or shorter than cephLatest, while its obligation stands is a
// data-integrity incident (FenceIncident), recorded until an operator
// acknowledges it once the entry is listed until 2106 again.

const (
	// fenceExpire is the duration every obligation's entry is added for.
	// The monitor adds it to its clock and saturates the sum at the
	// largest time it represents (utime_t's seconds are a uint32;
	// OSDMonitor.cc's `osd blocklist add`, utime.h's operator+=), so the
	// entry is listed until cephLatest whatever the time.
	fenceExpire = time.Duration(math.MaxUint32) * time.Second
	// obligationsVersion is the record format.
	obligationsVersion = 2
	// releaseHistory bounds the releases the record keeps;
	// closedIncidentHistory the acknowledged incidents.
	releaseHistory        = 100
	closedIncidentHistory = 100
	// minLapseWait is the least time the auditor waits for a shorter
	// entry to lapse before it looks again.
	minLapseWait = time.Second
)

// cephLatest is the latest expiry Ceph represents: 2106-02-07T06:28:15Z.
var cephLatest = time.Unix(math.MaxUint32, 0)

// DefaultFenceAuditInterval: see Config.FenceAuditInterval.
const DefaultFenceAuditInterval = time.Minute

// obligations is the cluster's durable record of every fence obligation.
type obligations struct {
	Version int `json:"version"`
	// FSID is the cluster's; the record is never another cluster's.
	FSID string `json:"fsid"`
	// Seq is the sequence number of the last obligation recorded: a
	// release names the Seq it saw (FenceRelease.AsOf).
	Seq uint64 `json:"seq"`
	// Entries are the blocklist entries owed, by entryKey.
	Entries map[string]*fenceEntry `json:"entries,omitempty"`
	// Incidents are the open incidents, and the last acknowledged ones.
	Incidents []*incidentRecord `json:"incidents,omitempty"`
	// Released are the last releases, newest last.
	Released []releaseRecord `json:"released,omitempty"`
	// IncidentSeq counts the incidents opened (incidentRecord.N).
	IncidentSeq uint64 `json:"incidentSeq,omitempty"`
	// Deletions are the recorded deletions of restricted volumes
	// (volumedeletion.go).
	Deletions []*volumeDeletion `json:"deletions,omitempty"`
}

// fenceEntry is one OSD blocklist entry and the obligations that need it.
type fenceEntry struct {
	// Range: Addr is a CIDR range (osd blocklist range), else a client's
	// address, ip:port/nonce (ip:0/0 is every client of the ip).
	Range bool   `json:"range,omitempty"`
	Addr  string `json:"addr"`
	// Refs are the obligations, by id. An entry without one is being
	// released: the auditor finishes that.
	Refs map[string]*fenceRef `json:"refs,omitempty"`
	// Installed: the entry was seen listed until cephLatest since it was
	// last found missing or shorter, or since its first obligation was
	// added to an entry without one. An installed entry found missing or
	// shorter is an incident; one not yet installed is a Fence in flight,
	// one a crash cut short, or one an incident left shorter.
	Installed bool `json:"installed,omitempty"`
}

// fenceRef is one obligation: one entry owed for one fence of a volume's
// holder.
type fenceRef struct {
	// ID is immutable and unique: Seq, and random bytes, so that no id
	// recurs even in a record made anew.
	ID  string `json:"id"`
	Seq uint64 `json:"seq"`
	// Pool is the RADOS pool of the volume (the VolumePool's provider).
	Pool   string `json:"pool"`
	Volume string `json:"volume"`
	// Cell is the UID of the ComputeCell it counts for (limit.go): the
	// holder's; empty if the volume's record names none.
	Cell string `json:"cell,omitempty"`
	// Holder is attachment/<id> (the attachment's client: its sessions
	// and its watch or lock), client/<gid> (a watcher or lock owner of the
	// image no session tells: dead, or cut off from the monitors) or
	// host/<ip> (a lost host's address, or the host of a fenced client).
	Holder string `json:"holder"`
	// Reason is the Fence's reason, or the verb (Unpublish, DeleteVolume);
	// UpTo the Fence's up_to_epoch (0 for the verbs).
	Reason string    `json:"reason,omitempty"`
	UpTo   int64     `json:"upTo,omitempty"`
	Since  time.Time `json:"since"`
}

// same reports whether f and o are the same fence of the same holder: a
// repeated call records its obligation once.
func (f *fenceRef) same(o *fenceRef) bool {
	return f.Pool == o.Pool && f.Volume == o.Volume && f.Holder == o.Holder && f.Reason == o.Reason && f.UpTo == o.UpTo
}

// incidentRecord is one data-integrity incident, open until acknowledged.
type incidentRecord struct {
	ID string `json:"id"`
	// N orders the incidents: the record's IncidentSeq when it opened.
	N     uint64    `json:"n,omitempty"`
	Entry string    `json:"entry"`
	Kind  string    `json:"kind"`
	At    time.Time `json:"at"`
	// Until is a shorter entry's expiry, as listed when found.
	Until *time.Time `json:"until,omitempty"`
	// Obligations, Pools and Volumes are the entry's when found.
	Obligations []string `json:"obligations"`
	Pools       []string `json:"pools"`
	Volumes     []string `json:"volumes"`
	// Reinstalled is when the entry was seen listed until cephLatest
	// again; nil while it is not.
	Reinstalled *time.Time `json:"reinstalled,omitempty"`
	// Note is the operator's, for an incident an operator opened
	// (IncidentRecordLost).
	Note string `json:"note,omitempty"`
	// Acknowledged is the operator's fence acknowledgement: the exclusion
	// is restored, and the incident no longer makes a pool's
	// FenceIntegrityHealthy False. It resolves no volume.
	Acknowledged *acknowledgement `json:"acknowledged,omitempty"`
	// Enumerated are, for an incident on every volume (allVolumes), the
	// volumes each pool's provider found in its pool the first time it
	// looked after the incident opened, by pool (volumeintegrity.go).
	Enumerated map[string][]string `json:"enumerated,omitempty"`
	// Resolutions are the operators' volume integrity resolutions, by
	// volume: each lifts the incident's restriction of that volume.
	Resolutions map[string]*resolution `json:"resolutions,omitempty"`
	// Retired are the volumes whose restriction was retired because their
	// image is verified permanently deleted (disposition Deleted,
	// volumedeletion.go), by volume.
	Retired map[string]*retirement `json:"retired,omitempty"`
}

// acknowledgement is an operator's acknowledgement of an incident.
type acknowledgement struct {
	At   time.Time `json:"at"`
	Note string    `json:"note"`
	// Verified is the entry's expiry as listed at the acknowledgement:
	// cephLatest, or nil when no obligation needs the entry any more.
	Verified *time.Time `json:"verified,omitempty"`
}

// releaseRecord is one operator release.
type releaseRecord struct {
	At          time.Time `json:"at"`
	Obligations []string  `json:"obligations"`
	AsOf        uint64    `json:"asOf"`
	Evidence    Evidence  `json:"evidence"`
	Note        string    `json:"note"`
	// Removed are the entries that went with them.
	Removed []string `json:"removed,omitempty"`
}

func attachmentHolder(att string) string { return "attachment/" + att }
func clientHolder(gid int64) string      { return "client/" + strconv.FormatInt(gid, 10) }
func hostHolder(ip netip.Addr) string    { return "host/" + ip.String() }

// newRecordID returns an id: seq, then random bytes.
func newRecordID(prefix string, seq uint64) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s%d-%s", prefix, seq, hex.EncodeToString(b))
}

// entryKey is the key of a blocklist entry, from how the provider adds it
// or how Ceph lists it: "addr ip:port/nonce" or "range ip/bits".
func entryKey(isRange bool, s string) (string, error) {
	if isRange {
		p, err := parseRange(s)
		if err != nil {
			return "", err
		}
		return "range " + p.String(), nil
	}
	a, err := canonAddr(s)
	if err != nil {
		return "", err
	}
	return "addr " + a, nil
}

// canonAddr parses a client address, [type:]ip:port/nonce, into
// ip:port/nonce ([ip]:port/nonce for IPv6).
func canonAddr(s string) (string, error) {
	hp, nonce, ok := strings.Cut(bareAddr(s), "/")
	if !ok {
		return "", fmt.Errorf("blocklist address %q has no nonce", s)
	}
	ap, err := netip.ParseAddrPort(hp)
	if err != nil {
		return "", fmt.Errorf("blocklist address %q: %w", s, err)
	}
	n, err := strconv.ParseUint(nonce, 10, 32)
	if err != nil {
		return "", fmt.Errorf("blocklist address %q: nonce: %w", s, err)
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()).String() + "/" + strconv.FormatUint(n, 10), nil
}

// parseRange parses a range as the provider adds it (ip/bits) or as Ceph
// lists it (ip:0/bits, [ip]:0/bits).
func parseRange(s string) (netip.Prefix, error) {
	if p, err := netip.ParsePrefix(s); err == nil {
		return p, nil
	}
	hp, bits, ok := strings.Cut(s, "/")
	if !ok {
		return netip.Prefix{}, fmt.Errorf("blocklist range %q has no length", s)
	}
	ap, err := netip.ParseAddrPort(hp)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("blocklist range %q: %w", s, err)
	}
	n, err := strconv.Atoi(bits)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("blocklist range %q: %w", s, err)
	}
	return ap.Addr().Unmap().Prefix(n)
}

// untilCephLatest reports whether an entry listed until until is listed
// until cephLatest, the latest expiry Ceph represents: the only expiry the
// provider adds (fenceExpire saturates there). An entry listed earlier,
// even decades ahead, was added by someone else or shortened: it lapses,
// and is not the fence the obligation needs.
func untilCephLatest(until time.Time) bool {
	return until.Unix() >= cephLatest.Unix()
}

// blocklistEntries returns the OSD blocklist, by entryKey, with each
// entry's expiry. Ceph 20 prints two JSON arrays: the addresses
// ({addr, until}), then the ranges ({range, until}).
func (c *cluster) blocklistEntries() (map[string]time.Time, error) {
	out, err := c.mon(map[string]any{"prefix": "osd blocklist ls", "format": "json"})
	if err != nil {
		return nil, err
	}
	return parseBlocklist(out)
}

func parseBlocklist(out []byte) (map[string]time.Time, error) {
	all := map[string]time.Time{}
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var entries []struct {
			Addr  string `json:"addr"`
			Range string `json:"range"`
			Until string `json:"until"`
		}
		if err := dec.Decode(&entries); err == io.EOF {
			return all, nil
		} else if err != nil {
			return nil, fmt.Errorf("decoding osd blocklist ls: %w", err)
		}
		for _, e := range entries {
			isRange, s := e.Range != "", e.Addr
			if isRange {
				s = e.Range
			}
			key, err := entryKey(isRange, s)
			if err != nil {
				// An entry another client added, in a form the provider
				// never adds: not the provider's to judge.
				continue
			}
			until, err := time.Parse("2006-01-02T15:04:05.999999-0700", strings.TrimSpace(e.Until))
			if err != nil {
				return nil, fmt.Errorf("osd blocklist ls: the expiry %q of %s: %w", e.Until, s, err)
			}
			all[key] = until
		}
	}
}

// addEntry adds an entry to the OSD blocklist for expire. Ceph keeps an
// entry that is listed already, with its expiry (OSDMap::apply_incremental
// inserts, never overwrites): an add never shortens, nor lengthens, a
// listed entry.
func (c *cluster) addEntry(isRange bool, addr string, expire time.Duration) error {
	if isRange {
		return c.blocklistRange(addr, expire)
	}
	return c.blocklist(addr, expire)
}

// removeEntry removes an entry from the OSD blocklist; a missing one is
// fine. Only a release calls it, for an entry no obligation needs.
func (c *cluster) removeEntry(isRange bool, addr string) error {
	cmd := map[string]any{"prefix": "osd blocklist", "blocklistop": "rm", "addr": addr}
	if isRange {
		cmd["range"] = "range"
	}
	_, err := c.mon(cmd)
	return err
}

// obligationTx is the fence obligations under their lock.
type obligationTx struct {
	l *locked
	o *obligations
}

// save writes the obligations, if the object is still the one read or
// last written.
func (tx *obligationTx) save() error {
	tx.o.Version = obligationsVersion
	b, err := json.Marshal(tx.o)
	if err != nil {
		return err
	}
	return tx.l.operate("writing the fence obligations", func(op *rados.WriteOp) { op.WriteFull(b) })
}

// withObligations runs fn with the cluster's fence obligations under
// their lock, renewed while fn runs. It checks, under the lock, that the
// record's home is still the one claimed (home.go).
func (s *store) withObligations(ctx context.Context, fn func(*obligationTx) error) error {
	return s.withFenceRecord(ctx, func(l *locked, h fenceHome) error {
		l.mu.Lock()
		o, ver, err := readObligations(l.sys, h)
		if err == nil {
			l.ver = ver
		}
		l.mu.Unlock()
		if err != nil {
			return err
		}
		return fn(&obligationTx{l: l, o: o})
	})
}

// withFenceRecord runs fn with the cluster's fence record object under its
// lock, renewed while fn runs, once it has checked that the record's home
// is still the one claimed (home.go). fn reads the object and sets l.ver,
// under l.mu.
func (s *store) withFenceRecord(ctx context.Context, fn func(*locked, fenceHome) error) error {
	h, err := s.c.fenceHome()
	if err != nil {
		return err
	}
	sys, err := s.c.homeIOCtx(h)
	if err != nil {
		return err
	}
	defer sys.Destroy()
	duration := s.duration
	if duration <= 0 {
		duration = lockDuration
	}
	cookie := newCookie()
	if err := s.lock(ctx, sys.IOContext, h.oid, cookie, duration); err != nil {
		return err
	}
	defer func() { _, _ = sys.Unlock(h.oid, lockName, cookie) }()
	if err := s.c.ensureClaim(h); err != nil {
		return err
	}
	l := &locked{sys: sys.IOContext, oid: h.oid}
	stop, err := s.keepRenewing(l, cookie, duration, func() (*ioContext, error) { return s.c.homeIOCtx(h) })
	if err != nil {
		return err
	}
	defer stop()
	return fn(l, h)
}

// errRecordLost: the cluster's fence record is missing, empty or
// unreadable while its home is claimed. The claim is made only once the
// record is written (claimHome), so a claimed home without a valid record
// lost it: every obligation it held is unknown, and no entry it owed is
// audited or reinstalled any more. It is never read as an empty record,
// nor written anew by the provider: FenceIntegrityHealthy is False (reason
// FenceRecordLost), every call that needs the record fails, and new access
// is refused, until an operator re-establishes it (ReestablishRecord).
var errRecordLost = fmt.Errorf("%w: the cluster's fence record is lost", errFenceNotKept)

// readObligations reads the obligations and the object's version. A
// missing or empty object (the lock creates one), or one that does not
// decode as this cluster's record, is errRecordLost.
func readObligations(ioctx *rados.IOContext, h fenceHome) (*obligations, uint64, error) {
	o := &obligations{}
	st, err := ioctx.Stat(h.oid)
	if errors.Is(err, rados.ErrNotFound) {
		return nil, 0, fmt.Errorf("%w: %s does not exist, though %s claims its home", errRecordLost, h.oid, fenceRecordEntity)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("reading the fence obligations: %w", err)
	}
	buf := make([]byte, max(st.Size, 1))
	n, err := ioctx.Read(h.oid, buf, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("reading the fence obligations: %w", err)
	}
	ver, err := ioctx.GetLastVersion()
	if err != nil {
		return nil, 0, err
	}
	if n == 0 {
		return nil, 0, fmt.Errorf("%w: %s is empty, though %s claims its home", errRecordLost, h.oid, fenceRecordEntity)
	}
	if err := json.Unmarshal(buf[:n], o); err != nil {
		return nil, 0, fmt.Errorf("%w: decoding %s: %w", errRecordLost, h.oid, err)
	}
	if o.Version != obligationsVersion {
		return nil, 0, fmt.Errorf("%w: %s is format version %d, want %d", errRecordLost, h.oid, o.Version, obligationsVersion)
	}
	if o.FSID != h.fsid {
		return nil, 0, fmt.Errorf("%w: %s is cluster %s's, not %s's", errRecordLost, h.oid, o.FSID, h.fsid)
	}
	return o, ver, nil
}

// unchanged checks that the record object is still the version this
// transaction read or last wrote: nobody wrote it since, even had the
// lock been lost (a renewal that failed, a broken lock). An incident is
// recorded only by a write of the record.
func (tx *obligationTx) unchanged() error {
	l := tx.l
	l.mu.Lock()
	defer l.mu.Unlock()
	op := rados.CreateReadOp()
	defer op.Release()
	op.AssertVersion(l.ver)
	if err := op.Operate(l.sys, l.oid, rados.OperationNoFlag); err != nil {
		if e := errno(err); e == int(syscall.ERANGE) || e == int(syscall.EOVERFLOW) {
			return errFenceRecordChanged
		}
		return fmt.Errorf("checking the fence record's version: %w", err)
	}
	return nil
}

// errFenceRecordChanged: the fence record changed while a call held its
// lock (the lock was lost). The caller retries.
var errFenceRecordChanged = errors.New("the fence record changed while this call held its lock (the lock was lost); retry")

// fenceBatch collects the entries one call obliged, to establish them
// (establish) before the call answers.
type fenceBatch struct {
	r      *Runtime
	ctx    context.Context
	volume string
	reason string
	upTo   int64
	keys   map[string]bool
	// rec is the volume's record, which names the cells (record.cellOf).
	rec *record
}

func (r *Runtime) newFenceBatch(ctx context.Context, rec *record, volume, reason string, upTo int64) *fenceBatch {
	return &fenceBatch{r: r, ctx: ctx, volume: volume, reason: reason, upTo: upTo, keys: map[string]bool{}, rec: rec}
}

// ref is the obligation of holder for b's fence.
func (b *fenceBatch) ref(holder string) *fenceRef {
	return &fenceRef{Pool: b.r.cfg.Pool, Volume: b.volume, Cell: b.rec.cellOf(holder), Holder: holder, Reason: b.reason, UpTo: b.upTo}
}

// owe records ref on e, once for the same fence of the same holder, and returns
// its new id, or "" if e has it. The caller saves the record.
func (tx *obligationTx) owe(e *fenceEntry, ref *fenceRef) string {
	for _, have := range e.Refs {
		if have.same(ref) {
			return ""
		}
	}
	if e.Refs == nil {
		e.Refs = map[string]*fenceRef{}
	}
	tx.o.Seq++
	ref.Seq, ref.ID, ref.Since = tx.o.Seq, newRecordID("", tx.o.Seq), time.Now().UTC()
	e.Refs[ref.ID] = ref
	return ref.ID
}

// add records the obligation of holder on the entry, then adds the entry
// to the OSD blocklist until cephLatest: the record comes first, so no
// entry is ever listed until 2106 without one. A repeated call (the same
// volume, holder, reason and up_to) records its obligation once; another
// fence of the same entry records one of its own, with an id of its own.
func (b *fenceBatch) add(holder string, isRange bool, addr string) error {
	key, err := entryKey(isRange, addr)
	if err != nil {
		return err
	}
	ref := b.ref(holder)
	err = b.r.store.withObligations(b.ctx, func(tx *obligationTx) error {
		if tx.o.Entries == nil {
			tx.o.Entries = map[string]*fenceEntry{}
		}
		e := tx.o.Entries[key]
		if e == nil {
			e = &fenceEntry{Range: isRange, Addr: addr}
			tx.o.Entries[key] = e
		}
		if len(e.Refs) == 0 {
			// New, or being released: not installed until seen listed.
			e.Installed = false
		}
		added := tx.owe(e, ref)
		if added != "" {
			if err := tx.save(); err != nil {
				return err
			}
		}
		err := b.r.cluster.addEntry(isRange, addr, b.r.cluster.fenceExpire)
		if errno(err) == int(syscall.EINVAL) && added != "" {
			// The monitors refuse the entry itself: no retry adds it, so
			// it is no obligation either.
			delete(e.Refs, added)
			if len(e.Refs) == 0 {
				delete(tx.o.Entries, key)
			}
			if serr := tx.save(); serr != nil {
				return errors.Join(err, serr)
			}
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("%w: recording or adding %s: %w", errFenceNotKept, key, err)
	}
	b.keys[key] = true
	return nil
}

// addHolder is add for one client's address, of holder.
func (b *fenceBatch) addHolder(holder string) func(addr string) error {
	return func(addr string) error { return b.add(holder, false, addr) }
}

// establish checks that every entry the batch obliged is listed until
// cephLatest, and adds those missing; it fails, with the non-transient
// UNSUPPORTED reason, when one is not: the call must not answer that the
// clients are cut off while their entry may lapse.
func (b *fenceBatch) establish() error {
	if len(b.keys) == 0 {
		return nil
	}
	return b.r.establish(b.ctx, slices.Sorted(maps.Keys(b.keys)))
}

// errFenceNotKept: a call could not record a fence obligation, add its
// entry, or see it listed until cephLatest. The call fails, non-transient
// (grpcError): it must not answer that a client is cut off while it may
// not stay so, and core reports a Fence that fails so as Failed.
// errNotEstablished is the last case: the entry is missing even after it
// was added, or listed to lapse before 2106 (which the provider does not
// replace while it is in force: see reconcileEntries).
var (
	errFenceNotKept   = errors.New("cannot keep the fence")
	errNotEstablished = fmt.Errorf("%w: the OSD blocklist does not list the entry until 2106", errFenceNotKept)
)

func (r *Runtime) establish(ctx context.Context, keys []string) error {
	var res reconcileResult
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		var err error
		res, err = r.reconcileEntries(tx, keys)
		return err
	})
	r.report(res.incidents)
	if err != nil {
		return fmt.Errorf("%w: %w", errFenceNotKept, err)
	}
	if len(res.failed) > 0 {
		return fmt.Errorf("%w: %s", errNotEstablished, strings.Join(res.failed, ", "))
	}
	return nil
}

// reconcileResult is what one reconcileEntries pass found.
type reconcileResult struct {
	// incidents are the incidents it opened.
	incidents []FenceIncident
	// failed are the entries still not listed until cephLatest.
	failed []string
	// lapse is the earliest expiry of an owed entry listed shorter: when
	// the auditor looks again, to add it once it has lapsed.
	lapse time.Time
}

// reconcileEntries brings the entries of keys (every entry, when nil) to
// what their obligations need, under the obligations' lock:
//   - an entry without an obligation is being released: it is removed
//     from the blocklist and from the record;
//   - one listed until cephLatest is installed;
//   - one missing is added, and verified listed until cephLatest;
//   - one listed shorter stays as it is: it is in force until it lapses,
//     Ceph keeps its expiry on a second add, and removing it to add it
//     anew would unfence its client meanwhile. It is added once it has
//     lapsed (reconcileResult.lapse), and fails establish until then.
//
// An installed entry found missing or shorter is an incident: someone
// removed or replaced it out of band, and while it was missing the fenced
// client may have written; that a reinstall cannot undo. The incident
// stays open until an operator acknowledges it (AcknowledgeIncident).
//
// It returns the incidents it opened, and the entries it could not
// establish.
func (r *Runtime) reconcileEntries(tx *obligationTx, keys []string) (reconcileResult, error) {
	var res reconcileResult
	if keys == nil {
		keys = slices.Sorted(maps.Keys(tx.o.Entries))
	}
	listed, err := r.cluster.blocklistEntries()
	if err != nil {
		return res, err
	}
	now := time.Now().UTC()
	changed, waits := false, 0
	var touched []string
	var addErr error
	for _, key := range keys {
		e := tx.o.Entries[key]
		if e == nil {
			continue
		}
		until, ok := listed[key]
		if len(e.Refs) == 0 {
			if ok {
				if err := r.cluster.removeEntry(e.Range, e.Addr); err != nil {
					return res, err
				}
				waits++
			}
			delete(tx.o.Entries, key)
			changed = true
			continue
		}
		if ok && untilCephLatest(until) {
			if !e.Installed {
				e.Installed, changed = true, true
				tx.o.reinstalled(key, now)
			}
			continue
		}
		if e.Installed {
			kind, u := IncidentMissing, (*time.Time)(nil)
			if ok {
				uu := until.UTC()
				kind, u = IncidentShortened, &uu
			}
			res.incidents = append(res.incidents, tx.o.open(key, e, kind, u, now))
			e.Installed, changed = false, true
		}
		if ok {
			// Shorter: left in force until it lapses.
			r.log.Warn("a fence entry is listed to lapse before 2106; it stays in force, and is added until 2106 once it has lapsed: Ceph keeps a listed entry's expiry, and removing it first would unfence its client",
				"entry", key, "until", until)
			res.failed = append(res.failed, key)
			if res.lapse.IsZero() || until.Before(res.lapse) {
				res.lapse = until
			}
			continue
		}
		if err := r.cluster.addEntry(e.Range, e.Addr, r.cluster.fenceExpire); err != nil {
			// The others are still reconciled, and what was found saved.
			addErr = errors.Join(addErr, fmt.Errorf("adding %s: %w", key, err))
			res.failed = append(res.failed, key)
			continue
		}
		touched = append(touched, key)
		waits++
	}
	if len(touched) > 0 {
		if listed, err = r.cluster.blocklistEntries(); err != nil {
			return res, err
		}
		for _, key := range touched {
			e := tx.o.Entries[key]
			if until, ok := listed[key]; ok && untilCephLatest(until) {
				e.Installed, changed = true, true
				tx.o.reinstalled(key, now)
			} else {
				res.failed = append(res.failed, key)
			}
		}
	}
	for i := range res.incidents {
		res.incidents[i].Reinstalled = tx.o.Entries[res.incidents[i].Entry].Installed
	}
	if changed {
		if err := tx.save(); err != nil {
			return res, err
		}
	}
	if err := r.cluster.blocklisted(waits); err != nil {
		return res, err
	}
	return res, addErr
}

// open records a new incident on entry key, and returns it.
func (o *obligations) open(key string, e *fenceEntry, kind string, until *time.Time, now time.Time) FenceIncident {
	o.IncidentSeq++
	in := &incidentRecord{ID: newRecordID("incident-", o.Seq), N: o.IncidentSeq, Entry: key, Kind: kind, At: now, Until: until}
	pools, vols := map[string]bool{}, map[string]bool{}
	for id, ref := range e.Refs {
		in.Obligations = append(in.Obligations, id)
		pools[ref.Pool], vols[ref.Volume] = true, true
	}
	slices.Sort(in.Obligations)
	in.Pools, in.Volumes = slices.Sorted(maps.Keys(pools)), slices.Sorted(maps.Keys(vols))
	o.Incidents = append(o.Incidents, in)
	o.trimIncidents()
	return in.public()
}

// reinstalled marks the open incidents of entry key reinstalled.
func (o *obligations) reinstalled(key string, now time.Time) {
	for _, in := range o.Incidents {
		if in.Entry == key && in.Acknowledged == nil && in.Reinstalled == nil {
			in.Reinstalled = &now
		}
	}
}

// trimIncidents keeps every incident with a part open (its fence not
// acknowledged, or a volume it implicates not resolved: closed) and the
// last closedIncidentHistory closed ones.
func (o *obligations) trimIncidents() {
	closed := 0
	for _, in := range o.Incidents {
		if in.closed() {
			closed++
		}
	}
	if closed <= closedIncidentHistory {
		return
	}
	drop := closed - closedIncidentHistory
	o.Incidents = slices.DeleteFunc(o.Incidents, func(in *incidentRecord) bool {
		if in.closed() && drop > 0 {
			drop--
			return true
		}
		return false
	})
}

// The kinds of FenceIncident.
const (
	// IncidentMissing: the entry was not on the OSD blocklist.
	IncidentMissing = "missing"
	// IncidentShortened: the entry was listed to lapse before 2106:
	// someone removed it and added it again for a while.
	IncidentShortened = "shortened"
	// IncidentRecordLost: the cluster's fence record was lost, and an
	// operator re-established it (ReestablishRecord). It names no entry and
	// no pool: it touches every pool.
	IncidentRecordLost = "record-lost"
)

// FenceIncident is a data-integrity incident: an OSD blocklist entry
// whose fence obligation stands was missing or shortened, so the fenced
// clients it cut off may have written while it was not in force. Its fence
// part stays open, and FenceIntegrityHealthy False, until an operator
// acknowledges it (AcknowledgeIncident), which needs the entry listed until
// 2106 again. Each volume it implicates stays restricted until an operator
// resolves it (ResolveVolumeIntegrity, volumeintegrity.go).
type FenceIncident struct {
	// ID is the incident's, to acknowledge it by.
	ID string
	// Entry is the entry as the provider keys it: "addr ip:port/nonce" or
	// "range ip/bits".
	Entry string
	Kind  string
	At    time.Time
	// Until is a shortened entry's expiry.
	Until *time.Time
	// Obligations are the entry's obligations (ids); Pools and Volumes
	// theirs.
	Obligations []string
	Pools       []string
	Volumes     []string
	// Reinstalled: the entry is listed until 2106 again.
	Reinstalled bool
	// Acknowledged: an operator acknowledged its fence part.
	Acknowledged bool
	// Note is the operator's, for IncidentRecordLost.
	Note string
	// AllVolumes: it implicates every volume of every pool (record-lost,
	// or an obligation of no known volume), not only Volumes.
	AllVolumes bool
	// Unresolved are the volumes it implicates, known by name, that no
	// operator resolved; Resolved the resolutions.
	Unresolved []string
	Resolved   []VolumeResolution
	// Deleted are the volumes whose restriction was retired because their
	// image is verified permanently deleted.
	Deleted []VolumeDeletion
}

func (in *incidentRecord) public() FenceIncident {
	return FenceIncident{ID: in.ID, Entry: in.Entry, Kind: in.Kind, At: in.At, Until: in.Until,
		Obligations: in.Obligations, Pools: in.Pools, Volumes: in.Volumes,
		Reinstalled: in.Reinstalled != nil, Acknowledged: in.Acknowledged != nil, Note: in.Note,
		AllVolumes: in.allVolumes(), Unresolved: in.unresolved(), Resolved: in.resolved(), Deleted: in.deleted()}
}

// resolved returns the incident's volume resolutions, by volume.
func (in *incidentRecord) resolved() []VolumeResolution {
	var out []VolumeResolution
	for _, v := range slices.Sorted(maps.Keys(in.Resolutions)) {
		res := in.Resolutions[v]
		out = append(out, VolumeResolution{Volume: v, Incident: in.ID, At: res.At, By: res.By, Note: res.Note})
	}
	return out
}

// Message says what happened and what it does not prove.
func (i FenceIncident) Message() string {
	if i.Kind == IncidentRecordLost {
		return fmt.Sprintf("data-integrity incident %s: the cluster's fence record was lost, and an operator re-established it (%s). Every obligation it held was lost with it: the %d entries listed until 2106 then were adopted as obligations of no known volume (%s), and a fence whose entry was missing or listed shorter is not enforced. A fenced client of any volume of any pool of the cluster may have written: verify every fenced client is cut off and acknowledge the incident's fence, then investigate each volume's data and resolve it (volume resolve-integrity)",
			i.ID, i.Note, len(i.Obligations), orNoObligation(i.Obligations))
	}
	what := "was missing from the OSD blocklist"
	if i.Kind == IncidentShortened {
		what = fmt.Sprintf("was listed to lapse at %s, before 2106", i.Until.Format(time.RFC3339))
	}
	done := "it was reinstalled, listed until 2106 again"
	switch {
	case i.Kind == IncidentShortened && !i.Reinstalled:
		done = "it stays in force until it lapses, and is added until 2106 then (removing it first would unfence its client)"
	case !i.Reinstalled:
		done = "it could NOT be reinstalled yet"
	}
	return fmt.Sprintf("data-integrity incident %s: the fence entry %s of obligation(s) %s %s; %s. A fenced client may have written to volume(s) %s of pool(s) %s while the entry was not in force, and reinstalling it cannot prove that it did not: acknowledge the incident's fence once the entry is listed until 2106 again, then investigate each volume's data and resolve it (volume resolve-integrity); new access to those volumes is refused until then",
		i.ID, i.Entry, strings.Join(i.Obligations, ", "), what, done, strings.Join(i.Volumes, ", "), strings.Join(i.Pools, ", "))
}

// report logs each incident as an error, hands it to
// Config.FenceIncident, and wakes the auditor, which revokes the unused
// credentials it covers.
func (r *Runtime) report(incidents []FenceIncident) {
	if len(incidents) > 0 && r.auditor != nil {
		select {
		case r.auditor.opened <- struct{}{}:
		default:
		}
	}
	for _, i := range incidents {
		r.log.Error(i.Message(), "incident", i.ID, "entry", i.Entry, "kind", i.Kind, "obligations", i.Obligations, "pools", i.Pools, "volumes", i.Volumes, "reinstalled", i.Reinstalled)
		if r.cfg.FenceIncident != nil {
			r.cfg.FenceIncident(i)
		}
	}
}

// FenceIntegrity is the condition FenceIntegrityHealthy of a pool: False,
// reason FenceIncident, while an incident that touches one of the pool's
// obligations is open; False, reason FenceRecordLost, while the cluster's
// fence record is lost (errRecordLost).
type FenceIntegrity struct {
	Healthy bool
	// Reason is FenceIncident or FenceRecordLost when not Healthy, else
	// NoOpenIncident.
	Reason  string
	Message string
	// Open are the open incidents.
	Open []FenceIncident
	// Unresolved are the volumes of the cluster, known by name, that an
	// incident restricts (volumeintegrity.go), after an audit: it does not
	// change Healthy, which a fence acknowledgement restores while the
	// volumes stay restricted.
	Unresolved []string
	// Obligations counts the standing fence obligations of the whole Ceph
	// cluster by the UID of the ComputeCell they count for (limit.go); ""
	// has those of no known cell. Nil while the record is lost.
	Obligations map[string]int
}

// The reasons of FenceIntegrity.
const (
	ReasonFenceIncident   = "FenceIncident"
	ReasonFenceRecordLost = "FenceRecordLost"
	ReasonNoOpenIncident  = "NoOpenIncident"
)

// lostIntegrity is every pool's FenceIntegrity while the record is lost.
func lostIntegrity(err error) FenceIntegrity {
	return FenceIntegrity{Reason: ReasonFenceRecordLost, Message: err.Error() +
		": every fence obligation of the cluster is unknown, and none is audited; new access is refused until an operator re-establishes the record (fence reestablish-record)"}
}

// anyPool is the Pool of an obligation (and an incident's Pools entry)
// that may be any pool's: one adopted when the record was re-established
// (ReestablishRecord), or the record's loss itself.
const anyPool = ""

// touches reports whether an incident concerns pool: it names it, or any
// pool.
func (in *incidentRecord) touches(pool string) bool {
	return pool == "" || len(in.Pools) == 0 || slices.Contains(in.Pools, pool) || slices.Contains(in.Pools, anyPool)
}

// integrityOf is pool's FenceIntegrity in o; every pool's for "".
func integrityOf(o *obligations, pool string) FenceIntegrity {
	fi := FenceIntegrity{Healthy: true, Reason: ReasonNoOpenIncident, Message: "no open fence incident", Unresolved: unresolvedVolumes(o), Obligations: o.byCell()}
	var ids []string
	for _, in := range o.Incidents {
		if in.Acknowledged == nil && in.touches(pool) {
			fi.Open = append(fi.Open, in.public())
			ids = append(ids, in.ID)
		}
	}
	if len(fi.Open) > 0 {
		fi.Healthy, fi.Reason = false, ReasonFenceIncident
		fi.Message = fmt.Sprintf("%d open fence incident(s) (%s): a fenced client may have written while its entry was not in force; acknowledge each once its entry is listed until 2106 again (fence acknowledge), then resolve each volume it implicates (volume resolve-integrity)",
			len(ids), strings.Join(ids, ", "))
	}
	return fi
}

// AuditFences checks every fence obligation's entry against the OSD
// blocklist, reinstalls each that is missing, and returns the incidents
// it opened (also reported: report). It finishes interrupted releases,
// retires the restrictions of deleted volumes verified gone, and revokes
// the unused credentials an open incident covers (revokeUnused).
func (r *Runtime) AuditFences(ctx context.Context) ([]FenceIncident, error) {
	res, fi, err := r.audit(ctx)
	if !errors.Is(err, errRecordLost) {
		// Retire the restrictions of deleted volumes verified gone now.
		r.retireDeletions(ctx)
	}
	if fi.restricted() {
		if rerr := r.revokeUnused(ctx); rerr != nil {
			err = errors.Join(err, fmt.Errorf("revoking the unused credentials: %w", rerr))
		}
	}
	return res.incidents, err
}

// restricted reports whether new access to some volume may be refused.
func (fi FenceIntegrity) restricted() bool { return !fi.Healthy || len(fi.Unresolved) > 0 }

// audit is AuditFences, with the pass's result and the pool's integrity:
// lostIntegrity, with errRecordLost, when the record is lost.
func (r *Runtime) audit(ctx context.Context) (reconcileResult, FenceIntegrity, error) {
	var res reconcileResult
	var fi FenceIntegrity
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		var err error
		res, err = r.reconcileEntries(tx, nil)
		if eerr := r.enumerate(tx); err == nil {
			err = eerr
		}
		fi = integrityOf(tx.o, r.cfg.Pool)
		return err
	})
	r.report(res.incidents)
	if errors.Is(err, errRecordLost) {
		fi = lostIntegrity(err)
	}
	if err == nil && len(res.failed) > 0 {
		err = fmt.Errorf("%w: %s", errNotEstablished, strings.Join(res.failed, ", "))
	}
	return res, fi, err
}

// FenceIntegrity returns the pool's FenceIntegrityHealthy condition, from
// the record: False, reason FenceRecordLost, when the record is lost.
func (r *Runtime) FenceIntegrity(ctx context.Context) (FenceIntegrity, error) {
	return r.integrity(ctx, r.cfg.Pool)
}

// integrity is pool's FenceIntegrity; every pool's for "".
func (r *Runtime) integrity(ctx context.Context, pool string) (FenceIntegrity, error) {
	var fi FenceIntegrity
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		fi = integrityOf(tx.o, pool)
		return nil
	})
	if errors.Is(err, errRecordLost) {
		return lostIntegrity(err), nil
	}
	return fi, err
}

// auditor audits the fences every Config.FenceAuditInterval until
// stopped, the first time at once: a restarted provider re-establishes
// the obligations before anything else may have removed them for long.
// It looks again sooner when an owed entry listed shorter lapses, to add
// it at once.
type auditor struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// opened wakes it at once: a call opened an incident (report).
	opened chan struct{}
}

func (r *Runtime) startAuditor() *auditor {
	ctx, cancel := context.WithCancel(context.Background())
	a := &auditor{cancel: cancel, opened: make(chan struct{}, 1)}
	if r.cfg.FenceAuditInterval < 0 {
		return a
	}
	a.wg.Go(func() {
		for first := true; ; first = false {
			wait := r.cfg.FenceAuditInterval
			res, fi, err := r.audit(ctx)
			if !errors.Is(err, errRecordLost) {
				r.retireDeletions(ctx)
			}
			if errors.Is(err, errRecordLost) {
				r.log.Error("FenceIntegrityHealthy=False ("+fi.Reason+"): "+fi.Message, "error", err)
				if r.cfg.FenceIntegrity != nil {
					r.cfg.FenceIntegrity(fi)
				}
			} else if err != nil && !errors.Is(err, errNotEstablished) {
				r.recoverFrom(err)
				r.log.Error("auditing the fence obligations", "error", err)
			} else {
				if first {
					r.logObligations(ctx)
				}
				if r.cfg.FenceIntegrity != nil {
					r.cfg.FenceIntegrity(fi)
				}
			}
			if fi.restricted() {
				if err := r.revokeUnused(ctx); err != nil && ctx.Err() == nil {
					r.recoverFrom(err)
					r.log.Error("revoking the unused credentials an open incident covers; the next audit goes on", "error", err)
				}
			}
			if !res.lapse.IsZero() {
				wait = min(wait, max(time.Until(res.lapse)+minLapseWait, minLapseWait))
			}
			select {
			case <-ctx.Done():
				return
			case <-a.opened:
			case <-time.After(wait):
			}
		}
	})
	return a
}

func (a *auditor) stop() {
	a.cancel()
	a.wg.Wait()
}

// logObligations logs how many fence obligations stand, at startup.
func (r *Runtime) logObligations(ctx context.Context) {
	obs, _, err := r.FenceObligations(ctx)
	if err != nil {
		return
	}
	entries := map[string]bool{}
	for _, o := range obs {
		entries[o.Entry] = true
	}
	r.log.Info("fence obligations re-established", "obligations", len(obs), "entries", len(entries))
}

func orNoObligation(ids []string) string {
	if len(ids) == 0 {
		return "none"
	}
	return strings.Join(ids, ", ")
}
