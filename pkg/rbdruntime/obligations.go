// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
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
// attachment's client, or a lost host, never expires, and stays until an
// operator releases it on evidence that the client can no longer write
// (ReleaseFence). Each entry is a fence obligation, recorded durably
// before it is added, in one object of the provider's namespace
// (obligationsOID). An entry may be owed for several reasons (one lost
// host's range for each of its volumes, one client's address fenced
// twice): the record keeps each reason as a reference, and only the
// release of the last one removes the entry. An auditor checks every
// entry against the OSD map at startup and periodically: one gone, or
// shortened, while its obligation stands is a data-integrity incident
// (FenceIncident), and is reinstalled.

const (
	// fenceExpire is the duration every obligation's entry is added for.
	// The monitor adds it to its clock and saturates the sum at the
	// largest time it represents (utime_t's seconds are a uint32;
	// OSDMonitor.cc's `osd blocklist add`, utime.h's operator+=), so the
	// entry is listed until cephLatest whatever the time.
	fenceExpire = time.Duration(math.MaxUint32) * time.Second
	// permanentHorizon: an entry listed until at least this far ahead, or
	// until cephLatest, never expires in any time that matters.
	permanentHorizon = 50 * 365 * 24 * time.Hour
	// obligationsOID is the fence obligations' object, in systemNamespace;
	// its cls_lock serializes every change to them and to their entries.
	obligationsOID     = "fence-obligations"
	obligationsVersion = 1
	// releaseHistory bounds the releases the object keeps; incidentHistory
	// the incidents per entry.
	releaseHistory  = 100
	incidentHistory = 20
)

// cephLatest is the latest expiry Ceph represents: 2106-02-07T06:28:15Z.
var cephLatest = time.Unix(math.MaxUint32, 0)

// DefaultFenceAuditInterval: see Config.FenceAuditInterval.
const DefaultFenceAuditInterval = time.Minute

// obligations is the durable record of every fence obligation.
type obligations struct {
	Version int `json:"version"`
	// Entries are the blocklist entries owed, by entryKey.
	Entries map[string]*fenceEntry `json:"entries,omitempty"`
	// Released are the last releases, newest last.
	Released []releaseRecord `json:"released,omitempty"`
}

// fenceEntry is one OSD blocklist entry and the obligations that need it.
type fenceEntry struct {
	// Range: Addr is a CIDR range (osd blocklist range), else a client's
	// address, ip:port/nonce (ip:0/0 is every client of the ip).
	Range bool   `json:"range,omitempty"`
	Addr  string `json:"addr"`
	// Refs are the obligations, by their id (volume/holder). An entry
	// without one is being released: the auditor finishes that.
	Refs map[string]*fenceRef `json:"refs,omitempty"`
	// Installed: the entry was seen listed, never to expire, since its
	// last reference was added to an entry without one. An installed
	// entry found missing or shortened is an incident; one not yet
	// installed is a Fence in flight, or one a crash cut short.
	Installed bool            `json:"installed,omitempty"`
	Incidents []entryIncident `json:"incidents,omitempty"`
}

// fenceRef is one obligation: what was fenced, of which volume, and why.
type fenceRef struct {
	Volume string `json:"volume"`
	// Holder is attachment/<id> (the attachment's client: its sessions
	// and its watch or lock), client/<gid> (a watcher or lock owner of the
	// image no session tells: dead, or cut off from the monitors) or
	// host/<ip> (a lost host's address, or the host of a fenced client).
	Holder string `json:"holder"`
	// Reason is the Fence's reason, or the verb (Unpublish, DeleteVolume).
	Reason string    `json:"reason,omitempty"`
	Since  time.Time `json:"since"`
}

func (f *fenceRef) id() string { return f.Volume + "/" + f.Holder }

// entryIncident is an incident the auditor found on an entry.
type entryIncident struct {
	At   time.Time `json:"at"`
	Kind string    `json:"kind"`
	// Until is a shortened entry's expiry.
	Until       *time.Time `json:"until,omitempty"`
	Reinstalled bool       `json:"reinstalled"`
}

// releaseRecord is one operator release.
type releaseRecord struct {
	At          time.Time `json:"at"`
	Obligations []string  `json:"obligations"`
	Evidence    Evidence  `json:"evidence"`
	Note        string    `json:"note"`
	// Removed are the entries that went with them.
	Removed []string `json:"removed,omitempty"`
}

func attachmentHolder(att string) string { return "attachment/" + att }
func clientHolder(gid int64) string      { return "client/" + strconv.FormatInt(gid, 10) }
func hostHolder(ip netip.Addr) string    { return "host/" + ip.String() }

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

// neverExpires reports whether an entry listed until until outlives
// anything that matters: it is Ceph's latest expiry (cephLatest, which
// nears with the years), or at least permanentHorizon after now.
func neverExpires(until, now time.Time) bool {
	return !until.Before(cephLatest) || until.Sub(now) >= permanentHorizon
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
// inserts, never overwrites): a longer one is set by removing it first.
func (c *cluster) addEntry(isRange bool, addr string, expire time.Duration) error {
	if isRange {
		return c.blocklistRange(addr, expire)
	}
	return c.blocklist(addr, expire)
}

// removeEntry removes an entry from the OSD blocklist; a missing one is
// fine.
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

// withObligations runs fn with the fence obligations under their lock,
// renewed while fn runs.
func (s *store) withObligations(ctx context.Context, fn func(*obligationTx) error) error {
	sys, err := s.c.ioctx(systemNamespace)
	if err != nil {
		return err
	}
	defer sys.Destroy()
	duration := s.duration
	if duration <= 0 {
		duration = lockDuration
	}
	cookie := newCookie()
	if err := s.lock(ctx, sys.IOContext, obligationsOID, cookie, duration); err != nil {
		return err
	}
	defer func() { _, _ = sys.Unlock(obligationsOID, lockName, cookie) }()
	o, ver, err := readObligations(sys.IOContext)
	if err != nil {
		return err
	}
	l := &locked{sys: sys.IOContext, oid: obligationsOID, ver: ver}
	stop, err := s.keepRenewing(l, cookie, duration)
	if err != nil {
		return err
	}
	defer stop()
	return fn(&obligationTx{l: l, o: o})
}

// readObligations reads the obligations and the object's version; an
// empty or missing object (the lock creates it) has none.
func readObligations(ioctx *rados.IOContext) (*obligations, uint64, error) {
	o := &obligations{Version: obligationsVersion}
	st, err := ioctx.Stat(obligationsOID)
	if errors.Is(err, rados.ErrNotFound) {
		return o, 0, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("reading the fence obligations: %w", err)
	}
	buf := make([]byte, max(st.Size, 1))
	n, err := ioctx.Read(obligationsOID, buf, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("reading the fence obligations: %w", err)
	}
	ver, err := ioctx.GetLastVersion()
	if err != nil {
		return nil, 0, err
	}
	if n == 0 {
		return o, ver, nil
	}
	if err := json.Unmarshal(buf[:n], o); err != nil {
		return nil, 0, fmt.Errorf("decoding the fence obligations: %w", err)
	}
	if o.Version != obligationsVersion {
		return nil, 0, fmt.Errorf("fence obligations version %d, want %d", o.Version, obligationsVersion)
	}
	return o, ver, nil
}

// fenceBatch collects the entries one call obliged, to establish them
// (establish) before the call answers.
type fenceBatch struct {
	r      *Runtime
	ctx    context.Context
	volume string
	reason string
	keys   map[string]bool
}

func (r *Runtime) newFenceBatch(ctx context.Context, volume, reason string) *fenceBatch {
	return &fenceBatch{r: r, ctx: ctx, volume: volume, reason: reason, keys: map[string]bool{}}
}

// add records the obligation of holder on the entry, then adds the entry
// to the OSD blocklist, never to expire: the record comes first, so no
// entry is ever listed for good without one.
func (b *fenceBatch) add(holder string, isRange bool, addr string) error {
	key, err := entryKey(isRange, addr)
	if err != nil {
		return err
	}
	ref := &fenceRef{Volume: b.volume, Holder: holder, Reason: b.reason}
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
		if e.Refs[ref.id()] == nil {
			if e.Refs == nil {
				e.Refs = map[string]*fenceRef{}
			}
			ref.Since = time.Now().UTC()
			e.Refs[ref.id()] = ref
			if err := tx.save(); err != nil {
				return err
			}
		}
		err := b.r.cluster.addEntry(isRange, addr, b.r.cluster.fenceExpire)
		if errno(err) == int(syscall.EINVAL) {
			// The monitors refuse the entry itself: no retry adds it, so
			// it is no obligation either.
			delete(e.Refs, ref.id())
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

// establish checks that every entry the batch obliged is listed, never to
// expire, and makes it so where it is not; it fails, with the
// non-transient UNSUPPORTED reason, when one cannot be: the call must
// not answer that the clients are cut off for good.
func (b *fenceBatch) establish() error {
	if len(b.keys) == 0 {
		return nil
	}
	return b.r.establish(b.ctx, slices.Sorted(maps.Keys(b.keys)))
}

// errFenceNotKept: a call could not record a fence obligation, add its
// entry, or see it listed never to expire. The call fails, non-transient
// (grpcError): it must not answer that a client is cut off for good, and
// core reports a Fence that fails so as Failed. errNotEstablished is the
// last case: the entry is not listed never to expire, even after it was
// added again.
var (
	errFenceNotKept   = errors.New("cannot keep the fence")
	errNotEstablished = fmt.Errorf("%w: the OSD blocklist does not keep the entry for good", errFenceNotKept)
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
	incidents []FenceIncident
	// failed are the entries still not listed never to expire.
	failed []string
	// entries and obligations are the entries and references standing.
	entries, obligations int
}

// reconcileEntries brings the entries of keys (every entry, when nil) to
// what their obligations need, under the obligations' lock:
//   - an entry without a reference is being released: it is removed from
//     the blocklist and from the record;
//   - one listed never to expire is installed;
//   - one missing, or listed to expire, is added again for good (a
//     listed one is removed first: Ceph keeps an entry's first expiry).
//     When it was installed, that is an incident: someone removed or
//     replaced it out of band, and while it was missing the fenced client
//     may have written. Reinstalling it cannot undo that.
//
// It returns the incidents, and the entries it could not establish.
func (r *Runtime) reconcileEntries(tx *obligationTx, keys []string) (reconcileResult, error) {
	var res reconcileResult
	if keys == nil {
		keys = slices.Sorted(maps.Keys(tx.o.Entries))
	}
	listed, err := r.cluster.blocklistEntries()
	if err != nil {
		return res, err
	}
	now := time.Now()
	changed, waits := false, 0
	var touched []string
	incident := map[string]bool{}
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
		if ok && neverExpires(until, now) {
			if !e.Installed {
				e.Installed, changed = true, true
			}
			continue
		}
		if e.Installed {
			in := entryIncident{At: now.UTC(), Kind: IncidentMissing}
			if ok {
				u := until.UTC()
				in.Kind, in.Until = IncidentShortened, &u
			}
			e.Incidents = append(e.Incidents, in)
			if len(e.Incidents) > incidentHistory {
				e.Incidents = e.Incidents[len(e.Incidents)-incidentHistory:]
			}
			incident[key], changed = true, true
		} else if ok {
			r.log.Warn("a fenced client's blocklist entry was listed to expire: replacing it with one that never expires; it is not listed for one OSD map epoch",
				"entry", key, "until", until)
		}
		if ok {
			if err := r.cluster.removeEntry(e.Range, e.Addr); err != nil {
				return res, err
			}
		}
		if err := r.cluster.addEntry(e.Range, e.Addr, r.cluster.fenceExpire); err != nil {
			return res, err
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
			until, ok := listed[key]
			fixed := ok && neverExpires(until, now)
			if fixed {
				e.Installed, changed = true, true
			} else {
				res.failed = append(res.failed, key)
			}
			if incident[key] {
				last := &e.Incidents[len(e.Incidents)-1]
				last.Reinstalled = fixed
				res.incidents = append(res.incidents, incidentOf(key, e, *last))
			}
		}
	}
	if changed {
		if err := tx.save(); err != nil {
			return res, err
		}
	}
	if err := r.cluster.blocklisted(waits); err != nil {
		return res, err
	}
	for _, e := range tx.o.Entries {
		res.entries++
		res.obligations += len(e.Refs)
	}
	return res, nil
}

// The kinds of FenceIncident.
const (
	// IncidentMissing: the entry was not on the OSD blocklist.
	IncidentMissing = "missing"
	// IncidentShortened: the entry was listed to expire: someone removed
	// it and added it again for a while.
	IncidentShortened = "shortened"
)

// FenceIncident is a data-integrity incident: an OSD blocklist entry
// whose fence obligation stands was missing or shortened, so the fenced
// clients it cut off may have written while it was not in force.
type FenceIncident struct {
	// Entry is the entry as the provider keys it: "addr ip:port/nonce" or
	// "range ip/bits".
	Entry string
	Kind  string
	// Until is a shortened entry's expiry.
	Until *time.Time
	// Obligations are the entry's obligations (volume/holder); Volumes
	// their volumes.
	Obligations []string
	Volumes     []string
	// Reinstalled: the entry is listed again, never to expire.
	Reinstalled bool
}

// Message says what happened and what it does not prove.
func (i FenceIncident) Message() string {
	what := "was missing from the OSD blocklist"
	if i.Kind == IncidentShortened {
		what = fmt.Sprintf("was listed to expire at %s", i.Until.Format(time.RFC3339))
	}
	done := "it was reinstalled, never to expire"
	if !i.Reinstalled {
		done = "it could NOT be reinstalled"
	}
	return fmt.Sprintf("data-integrity incident: the fence entry %s of %s %s; %s. A fenced client may have written to volume(s) %s while the entry was not in force, and reinstalling it cannot prove that it did not: check their data before trusting it",
		i.Entry, strings.Join(i.Obligations, ", "), what, done, strings.Join(i.Volumes, ", "))
}

func incidentOf(key string, e *fenceEntry, in entryIncident) FenceIncident {
	i := FenceIncident{Entry: key, Kind: in.Kind, Until: in.Until, Reinstalled: in.Reinstalled}
	vols := map[string]bool{}
	for id, ref := range e.Refs {
		i.Obligations = append(i.Obligations, id)
		vols[ref.Volume] = true
	}
	slices.Sort(i.Obligations)
	i.Volumes = slices.Sorted(maps.Keys(vols))
	return i
}

// report logs each incident as an error, and hands it to
// Config.FenceIncident.
func (r *Runtime) report(incidents []FenceIncident) {
	for _, i := range incidents {
		r.log.Error(i.Message(), "entry", i.Entry, "kind", i.Kind, "obligations", i.Obligations, "volumes", i.Volumes, "reinstalled", i.Reinstalled)
		if r.cfg.FenceIncident != nil {
			r.cfg.FenceIncident(i)
		}
	}
}

// AuditFences checks every fence obligation's entry against the OSD
// blocklist, reinstalls each that is missing or would expire, and returns
// the incidents (also reported: report). It finishes interrupted
// releases.
func (r *Runtime) AuditFences(ctx context.Context) ([]FenceIncident, error) {
	var res reconcileResult
	err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		var err error
		res, err = r.reconcileEntries(tx, nil)
		return err
	})
	r.report(res.incidents)
	if err == nil && len(res.failed) > 0 {
		err = fmt.Errorf("%w: %s", errNotEstablished, strings.Join(res.failed, ", "))
	}
	return res.incidents, err
}

// auditor audits the fences every Config.FenceAuditInterval until
// stopped, the first time at once: a restarted provider re-establishes
// its obligations before anything else may have removed them for long.
type auditor struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (r *Runtime) startAuditor() *auditor {
	ctx, cancel := context.WithCancel(context.Background())
	a := &auditor{cancel: cancel}
	if r.cfg.FenceAuditInterval < 0 {
		return a
	}
	a.wg.Go(func() {
		t := time.NewTicker(r.cfg.FenceAuditInterval)
		defer t.Stop()
		for first := true; ; first = false {
			if _, err := r.AuditFences(ctx); err != nil {
				r.recoverFrom(err)
				r.log.Error("auditing the fence obligations", "error", err)
			} else if first {
				r.logObligations(ctx)
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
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
	obs, err := r.FenceObligations(ctx)
	if err != nil {
		return
	}
	entries := map[string]bool{}
	for _, o := range obs {
		for _, e := range o.Entries {
			entries[e] = true
		}
	}
	r.log.Info("fence obligations re-established", "obligations", len(obs), "entries", len(entries))
}
