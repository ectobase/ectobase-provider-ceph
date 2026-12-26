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
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// How an obligation gets its entry onto the OSD blocklist, and off it. The
// monitors take about a second to commit a change of the blocklist, so none is
// made under the fence record's lock, which every cell's fences share: the
// record is changed before and after, in short transactions.
//
// The states of an entry in the record:
//   - intended: it has an obligation, and is not Installed. Someone adds it, or
//     died before it was confirmed;
//   - Installed: it has an obligation, and was read back from the OSD map,
//     listed until 2106;
//   - released: it has no obligation, and may still be listed. Someone removes
//     it, or died before that was recorded. Then it leaves the record.
//
// Two locks order this. The record's (withObligations) covers a transaction. The
// entries' (withEntries) covers a change of the blocklist from the transaction
// before it to the one after it: shared by all who add, exclusive for who
// removes. It is always taken before the record's. A grant takes neither, unless
// it finds an entry lost (admission.go), so it waits for no fence. What holds:
//
//  1. A call is OK only once its entries are Installed: each was seen on the
//     blocklist, under the record's lock, after it was added (reconcile), or is
//     Installed and listed now (established).
//  2. A crash leaves the entry intended or released, in the record, whatever is
//     listed: the record is written before the blocklist is changed, both ways.
//     The next audit, of any provider, finishes it. An add that is under way
//     cannot leave an entry nobody owns either: a removal waits for it, and the
//     entry stays in the record until the removal is done.
//  3. An intended entry counts as if it stood. Whoever reads the record sees the
//     obligation: no client is given an address that one is for, and a
//     release keeps an entry that any obligation is left on, intended or not. A
//     released entry is not owed again while someone removes it (owing takes the
//     entries' lock), so a removal lifts no newer fence.
//  4. Several processes: every decision is made on the record as read under its
//     lock, and written on the condition that it is unchanged.
//
// A process that stops for longer than the locks last (lockDuration), or whose
// command to the monitors times out, may have its change of the blocklist land
// late. The audit finds a fence that one lifted, and opens an incident.
//
// The calls of a process that wait at the same time share one pass
// (entryPasses), and the monitors commit what arrives together as one map: many
// obligations at once cost about as much as one.

// The most passes that run at once in a process, and the most changes of the
// blocklist one pass sends at once.
const (
	entryPasses   = 4
	entryCommands = 256
)

// owing is an obligation to record, and what became of it.
type owing struct {
	key     string
	isRange bool
	addr    string
	ref     *fenceRef
	// held fails if the call has lost its volume's lock: then ref is not recorded.
	held func() error
	// unheld is why it failed.
	unheld error
	// added: ref is a new obligation, not one recorded before.
	added bool
	err   error
}

// pass is what one call wants of a pass: owed recorded and installed, keys
// installed.
type pass struct {
	owed []*owing
	keys []string
	// failed are those of its keys that are not installed.
	failed []string
	err    error
}

// removal is what one call wants of a removal pass.
type removal struct {
	keys []string
	err  error
}

// entriesObject is the object of the entries' lock, beside the record.
func entriesObject(h fenceHome) string { return h.oid + ".entries" }

const entriesLockDesc = "ectobase fence entries"

// withEntries runs fn with the entries' lock (the top of this file), shared or
// exclusive, renewed while fn runs. held renews it at once, and fails if it was
// lost.
func (s *store) withEntries(ctx context.Context, shared bool, fn func(held func() error) error) error {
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
	oid, cookie := entriesObject(h), newCookie()
	take := func(flags *byte) (int, error) {
		if shared {
			return sys.LockShared(oid, lockName, cookie, "", entriesLockDesc, duration, flags)
		}
		return sys.LockExclusive(oid, lockName, cookie, entriesLockDesc, duration, flags)
	}
	if err := s.waitLock(ctx, func() (int, error) { return take(nil) }); err != nil {
		return fmt.Errorf("the lock of the fence entries: %w", err)
	}
	held := func() error {
		flags := byte(lockFlagMustRenew)
		if ret, err := take(&flags); err != nil || ret != 0 {
			return status.Errorf(codes.Unavailable, "the lock of the fence entries was lost (%d, %v); retry", ret, err)
		}
		return nil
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
				_ = held()
			}
		}
	}()
	defer func() {
		close(done)
		<-exited
		_, _ = sys.Unlock(oid, lockName, cookie)
	}()
	return fn(held)
}

// batcher runs the work of concurrent callers together. Its zero value is ready.
type batcher[T any] struct {
	mu      sync.Mutex
	waiting []batched[T]
	running int
}

type batched[T any] struct {
	v    T
	done chan struct{}
}

// do returns once run was called with v among others. At most limit runs are
// under way at once, and what comes meanwhile waits for the next one, together.
func (b *batcher[T]) do(v T, limit int, run func([]T)) {
	w := batched[T]{v, make(chan struct{})}
	b.mu.Lock()
	b.waiting = append(b.waiting, w)
	if b.running < limit {
		b.running++
		go b.work(run)
	}
	b.mu.Unlock()
	<-w.done
}

func (b *batcher[T]) work(run func([]T)) {
	for {
		b.mu.Lock()
		batch := b.waiting
		b.waiting = nil
		if len(batch) == 0 {
			b.running--
			b.mu.Unlock()
			return
		}
		b.mu.Unlock()
		vs := make([]T, len(batch))
		for i, w := range batch {
			vs[i] = w.v
		}
		run(vs)
		for _, w := range batch {
			close(w.done)
		}
	}
}

// inParallel runs f for 0 to n-1, at most entryCommands at once, and returns
// their errors.
func inParallel(n int, f func(i int) error) []error {
	errs := make([]error, n)
	slots := make(chan struct{}, entryCommands)
	var wg sync.WaitGroup
	for i := range n {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			errs[i] = f(i)
		})
	}
	wg.Wait()
	return errs
}

// settle runs p in a pass with those of the other calls that wait. It does not
// end with the caller's context: its locks and commands have timeouts of their
// own.
func (r *Runtime) settle(p *pass) {
	r.passes.do(p, entryPasses, func(ps []*pass) {
		var owed []*owing
		keys := map[string]bool{}
		for _, p := range ps {
			owed = append(owed, p.owed...)
			for _, o := range p.owed {
				keys[o.key] = true
			}
			for _, k := range p.keys {
				keys[k] = true
			}
		}
		res, err := r.reconcile(context.Background(), owed, slices.Sorted(maps.Keys(keys)))
		r.report(res.incidents)
		for _, p := range ps {
			p.err = err
			for _, k := range p.keys {
				if slices.Contains(res.failed, k) {
					p.failed = append(p.failed, k)
				}
			}
		}
	})
}

// established reports whether every entry of keys is installed, from the record
// as it is. One without an obligation was released meanwhile: nobody owes it.
func (r *Runtime) established(keys []string) (bool, error) {
	o, err := r.readFenceRecord()
	if err != nil {
		return false, err
	}
	listed, err := r.cluster.blocklistEntries()
	if err != nil {
		return false, err
	}
	for _, key := range keys {
		e := o.Entries[key]
		if e != nil && len(e.Refs) > 0 && (!e.Installed || !untilCephLatest(listed[key])) {
			return false, nil
		}
	}
	return true, nil
}

// reconcileResult is what one reconcile found.
type reconcileResult struct {
	// incidents are the incidents it opened.
	incidents []FenceIncident
	// failed are the entries still not listed until cephLatest.
	failed []string
	// released are the entries without an obligation: remove finishes them.
	released []string
	// lapse is the earliest expiry of an owed entry listed shorter: when
	// the auditor looks again, to add it once it has lapsed.
	lapse time.Time
	// addErr is why entries could not be added.
	addErr error
}

// reconcile records the obligations owed, and brings the entries of these and of
// keys (every entry, when nil) to what their obligations need:
//   - one listed until cephLatest is installed;
//   - one missing is added, and verified listed until cephLatest;
//   - one listed shorter stays as it is: it is in force until it lapses,
//     Ceph keeps its expiry on a second add, and removing it to add it
//     anew would unfence its client meanwhile. It is added once it has
//     lapsed (reconcileResult.lapse), and fails establish until then;
//   - one without an obligation is left to remove (reconcileResult.released).
//
// An installed entry found missing or shorter is an incident: someone
// removed or replaced it out of band, and while it was missing the fenced
// client may have written; that a reinstall cannot undo. The incident
// stays open until an operator acknowledges it (AcknowledgeIncident).
//
// Its error is about all of them: nothing is known to be installed. One about a
// single entry is in the result, and in the owing.
func (r *Runtime) reconcile(ctx context.Context, owed []*owing, keys []string) (reconcileResult, error) {
	var res reconcileResult
	err := r.store.withEntries(ctx, true, func(func() error) error {
		var missing []owing
		err := r.store.withObligations(ctx, func(tx *obligationTx) error {
			changed := false
			for _, o := range owed {
				if o.held != nil {
					// Under the record's lock: whoever has the volume's lock next, and ends this
					// fence (Unfence), waits for it, and finds ref. If the record's lock is lost
					// too, the save below fails.
					if o.unheld = o.held(); o.unheld != nil {
						continue
					}
				}
				if tx.o.Entries == nil {
					tx.o.Entries = map[string]*fenceEntry{}
				}
				e := tx.o.Entries[o.key]
				if e == nil {
					e = &fenceEntry{Range: o.isRange, Addr: o.addr}
					tx.o.Entries[o.key] = e
				}
				if len(e.Refs) == 0 {
					// New, or released: not installed until seen listed.
					e.Installed = false
				}
				added, noted := tx.owe(e, o.ref)
				o.added, changed = added, changed || noted
			}
			// Read under the record's lock: what was listed before may have
			// been removed since.
			listed, err := r.cluster.blocklistEntries()
			if err != nil {
				return err
			}
			judged, m := r.judge(tx.o, keys, listed, &res)
			missing = m
			if changed || judged {
				return tx.save()
			}
			return nil
		})
		if err != nil {
			return err
		}
		if len(missing) == 0 {
			return r.cluster.blocklisted(len(owed))
		}
		if err := faults.Hit("rbdruntime.entries.recorded"); err != nil {
			return err
		}
		errs := inParallel(len(missing), func(i int) error {
			return r.cluster.addEntry(missing[i].isRange, missing[i].addr, r.cluster.fenceExpire)
		})
		if err := faults.Hit("rbdruntime.entries.added"); err != nil {
			return err
		}
		err = r.store.withObligations(ctx, func(tx *obligationTx) error {
			listed, err := r.cluster.blocklistEntries()
			if err != nil {
				return err
			}
			changed := false
			for i, m := range missing {
				changed = r.confirm(tx.o, m.key, listed, errs[i], owed, &res) || changed
			}
			for i := range res.incidents {
				e := tx.o.Entries[res.incidents[i].Entry]
				res.incidents[i].Reinstalled = e != nil && e.Installed
			}
			if changed {
				return tx.save()
			}
			return nil
		})
		if err != nil {
			return err
		}
		return r.cluster.blocklisted(len(missing))
	})
	return res, err
}

// judge compares the entries of keys (every one, when nil) with what is listed.
// It returns whether it changed o, and the entries to add.
func (r *Runtime) judge(o *obligations, keys []string, listed map[string]time.Time, res *reconcileResult) (changed bool, missing []owing) {
	if keys == nil {
		keys = slices.Sorted(maps.Keys(o.Entries))
	}
	now := time.Now().UTC()
	for _, key := range keys {
		e := o.Entries[key]
		if e == nil {
			continue
		}
		if len(e.Refs) == 0 {
			res.released = append(res.released, key)
			continue
		}
		until, ok := listed[key]
		if ok && untilCephLatest(until) {
			if !e.Installed {
				e.Installed, changed = true, true
				o.reinstalled(key, now)
			}
			continue
		}
		if e.Installed {
			kind, u := IncidentMissing, (*time.Time)(nil)
			if ok {
				uu := until.UTC()
				kind, u = IncidentShortened, &uu
			}
			res.incidents = append(res.incidents, o.open(key, e, kind, u, now))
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
		missing = append(missing, owing{key: key, isRange: e.Range, addr: e.Addr})
	}
	return changed, missing
}

// confirm records the outcome of adding entry key: addErr, and what is listed
// now. It returns whether it changed o.
func (r *Runtime) confirm(o *obligations, key string, listed map[string]time.Time, addErr error, owed []*owing, res *reconcileResult) (changed bool) {
	e := o.Entries[key]
	if addErr != nil {
		for _, w := range owed {
			if w.key != key {
				continue
			}
			w.err = addErr
			if e != nil && w.added && errno(addErr) == int(syscall.EINVAL) {
				// The monitors refuse the entry itself: no retry adds it, so
				// it is no obligation either.
				delete(e.Refs, w.ref.ID)
				changed = true
			}
		}
		if changed && len(e.Refs) == 0 {
			delete(o.Entries, key)
			return true
		}
		res.addErr = errors.Join(res.addErr, fmt.Errorf("adding %s: %w", key, addErr))
	}
	if e == nil || len(e.Refs) == 0 {
		// Released meanwhile, on evidence: its removal waits for this pass.
		return changed
	}
	if until, ok := listed[key]; ok && untilCephLatest(until) {
		if !e.Installed {
			e.Installed, changed = true, true
			o.reinstalled(key, time.Now().UTC())
		}
		return changed
	}
	res.failed = append(res.failed, key)
	return changed
}

// finishRelease removes the entries of drop, whose last obligation a release
// took, and returns those removed, and those kept: owed anew meanwhile.
func (r *Runtime) finishRelease(drop []string) (removed, kept []string, err error) {
	if len(drop) == 0 {
		return nil, nil, nil
	}
	if err := r.remove(drop); err != nil {
		return nil, nil, fmt.Errorf("the obligations are released, but their entries %s are not removed yet; the next audit does it: %w", strings.Join(drop, ", "), err)
	}
	o, err := r.readFenceRecord()
	if err != nil {
		return nil, nil, err
	}
	for _, key := range drop {
		if o.Entries[key] == nil {
			removed = append(removed, key)
		} else {
			kept = append(kept, key)
		}
	}
	return removed, kept, nil
}

// remove takes the entries of keys that have no obligation off the blocklist,
// then out of the record.
func (r *Runtime) remove(keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	rm := &removal{keys: keys}
	r.removals.do(rm, 1, func(rms []*removal) {
		all := map[string]bool{}
		for _, rm := range rms {
			for _, k := range rm.keys {
				all[k] = true
			}
		}
		err := r.removeReleased(context.Background(), slices.Sorted(maps.Keys(all)))
		for _, rm := range rms {
			rm.err = err
		}
	})
	return rm.err
}

func (r *Runtime) removeReleased(ctx context.Context, keys []string) error {
	return r.store.withEntries(ctx, false, func(held func() error) error {
		// Nobody owes an entry without an obligation while this holds the
		// entries' lock, nor adds one.
		var released []owing
		if err := r.store.withObligations(ctx, func(tx *obligationTx) error {
			for _, key := range keys {
				if e := tx.o.Entries[key]; e != nil && len(e.Refs) == 0 {
					released = append(released, owing{key: key, isRange: e.Range, addr: e.Addr})
				}
			}
			return nil
		}); err != nil || len(released) == 0 {
			return err
		}
		listed, err := r.cluster.blocklistEntries()
		if err != nil {
			return err
		}
		if err := faults.Hit("rbdruntime.entries.removing"); err != nil {
			return err
		}
		// The last look before what cannot be undone.
		if err := held(); err != nil {
			return err
		}
		errs := inParallel(len(released), func(i int) error {
			if _, ok := listed[released[i].key]; !ok {
				return nil
			}
			return r.cluster.removeEntry(released[i].isRange, released[i].addr)
		})
		if err := faults.Hit("rbdruntime.entries.removed"); err != nil {
			return err
		}
		if err := r.store.withObligations(ctx, func(tx *obligationTx) error {
			changed := false
			for i, x := range released {
				if e := tx.o.Entries[x.key]; errs[i] == nil && e != nil && len(e.Refs) == 0 {
					delete(tx.o.Entries, x.key)
					changed = true
				}
			}
			if !changed {
				return nil
			}
			return tx.save()
		}); err != nil {
			return err
		}
		return errors.Join(append(errs, r.cluster.blocklisted(len(released)))...)
	})
}
