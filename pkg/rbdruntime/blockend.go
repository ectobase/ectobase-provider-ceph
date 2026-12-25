// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	mathrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// How the block of a cut-off client ends by itself.
//
// A krbd client writes again as soon as its entry is gone, if an OSD still takes
// what it has: a connection, or a ticket for a new one. The end of its user ends
// neither. So the entry goes once Ceph shows that both are gone. No host is asked,
// and no time is measured.
//
// An OSD takes a ticket only if it has the secret that sealed it. The monitors
// number these secrets, and make a new one about every ticket lifetime. An OSD has
// three at most, without a gap, and new tickets are sealed with the middle or the
// highest one. The steps, for all obligations of the pool at once:
//
//  1. The Fence, or whoever cuts a client off: it blocks the address, and ends the
//     right to write of the user (cut). A user that an obligation names never gets it
//     back, also if the Fence died half way (checkNotEnded).
//  2. N is noted, the highest number of the secrets, from the same answer of the
//     monitors that shows the user's end. No ticket with the old rights has a
//     higher number.
//  3. The lowest number is N+2 or more. If the highest is below N, the secrets were
//     thrown away, and the numbers begin anew: N is noted again.
//  4. A new user is made, and logs in. A monitor that has not seen step 3 does not
//     know it, and refuses the login. So its tickets are of now.
//  5. Every OSD of the map answers that user, and names no connection of the user
//     that was cut off. An OSD that takes the ticket has no secret any more that
//     sealed an old one. One that is marked down is asked too: it may live on.
//  6. The user that a Fence kept for the host is deleted (revokeUsers). The
//     obligation is what leads to it, so it goes before that.
//  7. The obligation goes, and with the last one the entry, as in every release.
//
// Whatever fails: the entry stays, and the next pass begins at step 3. Only N
// outlives a pass. It is on record, with the obligation. Any number of processes
// may run passes: each counts only the login of the user that it made itself, and
// releases only the obligations that it proved. The model is core's
// models/tla/TicketRule.tla.

// blockEndWait is the most that lies between two passes. Each wait is drawn anew
// up to it. It spaces the load, and proves nothing.
const blockEndWait = 15 * time.Minute

// osdQuestions is how many OSDs a pass asks at once.
const osdQuestions = 32

// EvidenceNoTicketNoConnection is not an operator's: every OSD showed that it takes
// no ticket of the client any more, and has no connection of it.
const EvidenceNoTicketNoConnection Evidence = "no-ticket-no-connection"

// The reasons for which a block does not end by itself (Config.BlocksHeld). One that
// only waits for the secrets to turn over has none.
const (
	// HeldByOSD: an OSD does not answer, or refuses the new ticket. It holds every
	// block of the cluster, until it answers or is purged.
	HeldByOSD = "osd"
	// HeldByConnection: an OSD has a connection of the client.
	HeldByConnection = "connection"
	// HeldByOption: an OSD's osd_discard_disconnected_ops is off, so it may do what
	// a client asked for that is gone.
	HeldByOption = "option"
	// HeldByCeph: the monitors do not say which secrets there are (before Ceph
	// 20.2.4), or the pass failed.
	HeldByCeph = "ceph"
	// HeldByUser: the user can still write. The Fence has not ended yet.
	HeldByUser = "user"
	// HeldForOperator: only an operator can release it (fence release): a range, an
	// adopted entry, or an obligation that does not name its users.
	HeldForOperator = "operator"
)

// HeldReasons are all of them.
var HeldReasons = []string{HeldByOSD, HeldByConnection, HeldByOption, HeldByCeph, HeldByUser, HeldForOperator}

// secretTurns is how far the lowest number has to be above N.
const secretTurns = 2

// secretsKept is how many secrets the monitors keep for the OSDs' tickets (Ceph's
// KEY_ROTATE_NUM).
const secretsKept = 3

// ticketState is what the monitors say in one answer.
type ticketState struct {
	// lowest and highest are the numbers of the secrets that seal the tickets for
	// the OSDs.
	lowest, highest uint64
	// users are the caps for the OSDs of every cephx user, by entity.
	users map[string]string
}

// errNoTicketState: the monitors do not know the question.
var errNoTicketState = errors.New("the monitors do not know auth dump-keys: Ceph 20.2.4 or later has it")

// ticketCeph is what a pass asks of Ceph; a test has its own.
type ticketCeph interface {
	ticketState() (*ticketState, error)
	// osds are the OSDs of the map, also those that are down.
	osds() ([]int, error)
	// askers is the prefix of the names of the pool's asking users, and makeAsker
	// makes one, and logs in.
	askers() (string, error)
	makeAsker(entity string) (asker, error)
	deleteUser(entity string) error
}

// asker is a login of an asking user.
type asker interface {
	// connections are the entities of the connections that OSD osd has.
	connections(osd int) (map[string]bool, error)
	// discards reports whether osd drops what a client asked for that is gone.
	discards(osd int) (bool, error)
	// close ends the connection, and with it the tickets: they outlive their user.
	close()
}

// blockEnder runs the passes.
type blockEnder struct {
	ceph ticketCeph
	log  func(reason, message string)

	// said is what the log said last, by reason.
	said map[string]string
	// swept: a pass looked for askers that a dead process left, and none stayed since.
	swept bool
	// wait is blockEndWait; a test has a shorter one.
	wait time.Duration
}

// endingUsers are the entities of the users that a client which ref cuts off may have
// had: 1 to Serial of its attachment. Nil: ref does not say.
func (f *fenceRef) endingUsers() []string {
	att, ok := strings.CutPrefix(f.Holder, attachmentHolder(""))
	if !ok || f.Serial == 0 {
		return nil
	}
	var out []string
	for s := int64(1); s <= f.Serial; s++ {
		out = append(out, "client."+rbdconn.User(att, s))
	}
	return out
}

// ends says what the obligation f of e waits for, with what the monitors say (st, err).
func (f *fenceRef) ends(e *fenceEntry, st *ticketState, err error) string {
	switch {
	case e.Range || f.endingUsers() == nil:
		return "only by fence release"
	case errors.Is(err, errNoTicketState):
		return "only by fence release: Ceph is older than 20.2.4"
	case err != nil:
		return "unknown: no clear answer to auth dump-keys"
	case f.Secret == 0 || st.highest < f.Secret:
		return "by itself: waits for a pass (none with --end-fence-blocks=false)"
	case st.lowest < f.Secret+secretTurns:
		return fmt.Sprintf("by itself: secrets from %d, needs %d (never with --end-fence-blocks=false)", st.lowest, f.Secret+secretTurns)
	}
	return "by itself: due, the provider's log says what holds it (never with --end-fence-blocks=false)"
}

// mayWrite reports whether entity is a user of volume ns that has more than
// rbdconn.ExcludedCaps. Caps that name no volume, or that the answer lacks, count too.
func (s *ticketState) mayWrite(entity, pool, ns string) bool {
	osd, ok := s.users[entity]
	return ok && !rbdconn.CapsExcluded(osd) && (rbdconn.CapsOn(osd, pool, ns) || !strings.Contains(osd, " namespace="))
}

// dueBlock is an obligation that may end by itself, and the users that it is for.
type dueBlock struct {
	key   string
	ref   *fenceRef
	users []string
}

// endBlocks is one pass. It returns how many entries wait for each of HeldReasons:
// after an error, all of them for Ceph. Nil: nothing is known.
func (r *Runtime) endBlocks(ctx context.Context) (map[string]int, error) {
	w := &blockWait{on: map[string]map[string]bool{}, why: map[string]string{}}
	o, err := r.readFenceRecord()
	if err != nil {
		return nil, err
	}
	var all []dueBlock
	for _, key := range slices.Sorted(maps.Keys(o.Entries)) {
		e := o.Entries[key]
		for _, id := range slices.Sorted(maps.Keys(e.Refs)) {
			ref := e.Refs[id]
			switch users := ref.endingUsers(); {
			case ref.Pool != r.cfg.Pool && ref.Pool != anyPool:
				// Its own provider's.
			case e.Range || users == nil:
				w.hold(HeldForOperator, key, "only fence release ends "+key)
			case e.Installed:
				all = append(all, dueBlock{key, ref, users})
			}
		}
	}
	if len(all) > 0 || !r.ender.swept {
		if err = r.endProven(ctx, all, w); err != nil {
			for _, d := range all {
				w.hold(HeldByCeph, d.key, err.Error())
			}
		}
		if errors.Is(err, errNoTicketState) {
			err = nil // It is no failure: they stay, as before Ceph could say it.
		}
	}
	return w.done(r.ender), err
}

// endProven ends those of all that Ceph shows to be over, and notes in w what holds
// the others.
func (r *Runtime) endProven(ctx context.Context, all []dueBlock, w *blockWait) error {
	st, err := r.ender.ceph.ticketState()
	if err != nil {
		return err
	}
	if err := r.sweepAskers(st); err != nil {
		return err
	}
	// Steps 2 and 3.
	note, proven := map[string]uint64{}, []dueBlock{}
	for _, d := range all {
		if i := slices.IndexFunc(d.users, func(u string) bool { return st.mayWrite(u, d.ref.Pool, d.ref.Volume) }); i >= 0 {
			w.hold(HeldByUser, d.key, d.users[i]+" can still write")
			if d.ref.Secret != 0 {
				note[d.ref.ID] = 0
			}
			continue
		}
		switch n := d.ref.Secret; {
		case n == 0 || st.highest < n:
			note[d.ref.ID] = st.highest
		case st.lowest >= n+secretTurns:
			proven = append(proven, d)
		}
	}
	if err := r.noteSecrets(ctx, note); err != nil || len(proven) == 0 {
		return err
	}
	if err := errors.Join(ctx.Err(), faults.Hit("rbdruntime.blockend.waited")); err != nil {
		return err
	}

	// Steps 4 and 5.
	seen, reason, why, err := r.askOSDs(ctx)
	if err != nil {
		return err
	}
	if reason != "" {
		for _, d := range proven {
			w.hold(reason, d.key, why)
		}
		return nil
	}
	proven = slices.DeleteFunc(proven, func(d dueBlock) bool {
		for _, u := range d.users {
			if osd, ok := seen[u]; ok {
				w.hold(HeldByConnection, d.key, fmt.Sprintf("osd.%d has a connection of %s", osd, u))
				return true
			}
		}
		return false
	})
	if err := faults.Hit("rbdruntime.blockend.asked"); err != nil {
		return err
	}

	// Step 6.
	kept := map[string]bool{}
	for _, d := range proven {
		for _, u := range d.users {
			if osd, ok := st.users[u]; ok && rbdconn.CapsOn(osd, d.ref.Pool, d.ref.Volume) {
				kept[u] = true
			}
		}
	}
	gone := slices.Sorted(maps.Keys(kept))
	if err := errors.Join(inParallel(len(gone), func(i int) error { return r.ender.ceph.deleteUser(gone[i]) })...); err != nil {
		return fmt.Errorf("deleting the users of clients that are gone: %w", err)
	}
	if err := faults.Hit("rbdruntime.blockend.deleted"); err != nil {
		return err
	}

	// Step 7.
	var ids []string
	for _, d := range proven {
		ids = append(ids, d.ref.ID)
	}
	return r.releaseProven(ctx, ids)
}

// noteSecrets puts N on record for the obligations n; 0 takes it off.
func (r *Runtime) noteSecrets(ctx context.Context, n map[string]uint64) error {
	if len(n) == 0 {
		return nil
	}
	return r.store.withObligations(ctx, func(tx *obligationTx) error {
		for _, e := range tx.o.Entries {
			for id, ref := range e.Refs {
				if v, ok := n[id]; ok {
					ref.Secret = v
				}
			}
		}
		return tx.save()
	})
}

// releaseProven releases the obligations ids, and removes the entries that no other
// one needs.
func (r *Runtime) releaseProven(ctx context.Context, ids []string) error {
	var drop, released []string
	if err := r.store.withObligations(ctx, func(tx *obligationTx) error {
		for _, e := range tx.o.Entries {
			for id := range e.Refs {
				if slices.Contains(ids, id) {
					released = append(released, id)
				}
			}
		}
		if len(released) == 0 {
			return nil
		}
		slices.Sort(released)
		drop, _ = tx.o.release(releaseRecord{At: time.Now().UTC(), Obligations: released, AsOf: tx.o.Seq, Evidence: EvidenceNoTicketNoConnection,
			Note: "no OSD takes a ticket of these clients any more, and none has a connection of them"})
		return tx.save()
	}); err != nil || len(released) == 0 {
		return err
	}
	if err := faults.Hit("rbdruntime.blockend.released"); err != nil {
		return err
	}
	removed, kept, err := r.finishRelease(drop)
	if err != nil {
		return err
	}
	r.log.Info("ended the blocks of clients that can write no more", "obligations", released, "removed", removed, "kept", kept)
	return nil
}

// sweepAskers deletes the pool's asking users that a process left which died in a
// pass. That of a pass in another process goes too: its login fails, or it goes on
// with the tickets that it has.
func (r *Runtime) sweepAskers(st *ticketState) error {
	prefix, err := r.ender.ceph.askers()
	if err != nil {
		return err
	}
	for _, u := range slices.Sorted(maps.Keys(st.users)) {
		if !strings.HasPrefix(u, prefix) {
			continue
		}
		if err := r.ender.ceph.deleteUser(u); err != nil {
			return err
		}
		r.log.Info("deleted an asking user that was left over", "user", u)
	}
	r.ender.swept = true
	return nil
}

// askOSDs asks every OSD with a user of this call's own (steps 4 and 5). It returns
// the entities that have a connection, each with an OSD that has it; or the reason
// for which that proves nothing, and why.
func (r *Runtime) askOSDs(ctx context.Context) (seen map[string]int, reason, why string, err error) {
	prefix, err := r.ender.ceph.askers()
	if err != nil {
		return nil, "", "", err
	}
	entity := prefix + newCookie()
	defer func() {
		// Also after an error: the user may have been made.
		if derr := r.ender.ceph.deleteUser(entity); derr != nil {
			r.ender.swept = false // so there is a next pass, also with nothing due
			r.log.Warn("deleting the asking user; the next pass does it", "user", entity, "error", derr)
		}
	}()
	a, err := r.ender.ceph.makeAsker(entity)
	if err != nil {
		return nil, "", "", err
	}
	defer a.close()
	if err := faults.Hit("rbdruntime.blockend.login"); err != nil {
		return nil, "", "", err
	}
	osds, err := r.ender.ceph.osds()
	if err != nil {
		return nil, "", "", err
	}
	type answer struct {
		conns    map[string]bool
		discards bool
		err      error
	}
	answers := make([]answer, len(osds))
	slots := make(chan struct{}, osdQuestions)
	var wg sync.WaitGroup
	for i, osd := range osds {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			x := &answers[i]
			if x.err = ctx.Err(); x.err != nil {
				return
			}
			if x.discards, x.err = a.discards(osd); x.err == nil {
				x.conns, x.err = a.connections(osd)
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, "", "", err
	}
	seen = map[string]int{}
	var silent, keeps []string
	for i, x := range answers {
		switch {
		case x.err != nil:
			silent = append(silent, fmt.Sprintf("osd.%d does not answer, or refuses a new ticket (%v)", osds[i], x.err))
		case !x.discards:
			keeps = append(keeps, fmt.Sprintf("osd.%d: osd_discard_disconnected_ops is off", osds[i]))
		}
		for u := range x.conns {
			if _, ok := seen[u]; !ok {
				seen[u] = osds[i]
			}
		}
	}
	switch {
	case len(osds) == 0:
		return nil, HeldByOSD, "the map has no OSD", nil
	case len(silent) > 0:
		return nil, HeldByOSD, summarize(silent), nil
	case len(keeps) > 0:
		return nil, HeldByOption, summarize(keeps), nil
	}
	return seen, "", "", nil
}

// summarize joins the first of msgs, and says how many more there are.
func summarize(msgs []string) string {
	const most = 5
	if len(msgs) <= most {
		return strings.Join(msgs, "; ")
	}
	return fmt.Sprintf("%s; and %d more", strings.Join(msgs[:most], "; "), len(msgs)-most)
}

// blockWait is what a pass found that holds entries.
type blockWait struct {
	on  map[string]map[string]bool
	why map[string]string
}

func (w *blockWait) hold(reason, key, why string) {
	if w.on[reason] == nil {
		w.on[reason], w.why[reason] = map[string]bool{}, why
	}
	w.on[reason][key] = true
}

// done logs what changed since the last pass, and counts.
func (w *blockWait) done(e *blockEnder) map[string]int {
	held := map[string]int{}
	for _, reason := range HeldReasons {
		held[reason] = len(w.on[reason])
		if why := w.why[reason]; why != e.said[reason] {
			e.said[reason] = why
			e.log(reason, why)
		}
	}
	return held
}

func newBlockEnder(r *Runtime) *blockEnder {
	return &blockEnder{ceph: clusterTickets{r.cluster}, wait: blockEndWait, said: map[string]string{}, log: func(reason, why string) {
		if why == "" {
			r.log.Info("this holds no block any more", "reason", reason)
			return
		}
		r.log.Warn("blocks cannot end by themselves", "reason", reason, "why", why)
	}}
}

// endBlocksUntil runs passes until ctx ends, the first after a random wait. With
// Config.KeepFenceBlocks it runs none.
func (r *Runtime) endBlocksUntil(ctx context.Context) {
	if r.cfg.KeepFenceBlocks {
		r.log.Info("no block of a former client ends by itself: that is switched off")
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(mathrand.N(r.ender.wait)):
		}
		held, err := r.endBlocks(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			r.recoverFrom(err)
			r.log.Error("a pass that ends blocks failed; the next one goes on", "error", err)
		}
		if held != nil && r.cfg.BlocksHeld != nil {
			r.cfg.BlocksHeld(held)
		}
	}
}

// clusterTickets is ticketCeph of a cluster.
type clusterTickets struct{ *cluster }

func (c clusterTickets) ticketState() (*ticketState, error) {
	out, err := c.mon(map[string]any{"prefix": "auth dump-keys", "format": "json"})
	if errno(err) == int(syscall.EINVAL) {
		return nil, fmt.Errorf("%w (%w)", errNoTicketState, err)
	}
	if err != nil {
		return nil, err
	}
	return parseTicketState(out)
}

type cephEntity struct {
	Type string `json:"type_str"`
	ID   string `json:"id"`
}

func (e cephEntity) String() string { return e.Type + "." + e.ID }

// parseTicketState reads the answer to auth dump-keys. It has no keys, only their
// numbers and times.
func parseTicketState(out []byte) (*ticketState, error) {
	var a struct {
		Data struct {
			Secrets []struct {
				Entity cephEntity `json:"entity"`
				Auth   struct {
					Caps []struct {
						Service string `json:"service_name"`
						Spec    string `json:"access_spec"`
					} `json:"caps"`
				} `json:"auth"`
			} `json:"secrets"`
			Rotating []struct {
				Entity  cephEntity `json:"entity"`
				Secrets struct {
					Keys []struct {
						ID uint64 `json:"id"`
					} `json:"keys"`
				} `json:"secrets"`
			} `json:"rotating_secrets"`
		} `json:"data"`
	}
	if err := json.Unmarshal(out, &a); err != nil {
		return nil, fmt.Errorf("decoding auth dump-keys: %w", err)
	}
	st := &ticketState{users: map[string]string{}}
	for _, s := range a.Data.Secrets {
		// The caps come with their length before them, as four bytes.
		caps := ""
		for _, c := range s.Auth.Caps {
			if c.Service == "osd" {
				caps = c.Spec
			}
		}
		st.users[s.Entity.String()] = caps
	}
	var ids []uint64
	for _, r := range a.Data.Rotating {
		if r.Entity.Type == "osd" {
			for _, k := range r.Secrets.Keys {
				ids = append(ids, k.ID)
			}
		}
	}
	if len(st.users) == 0 {
		return nil, errors.New("auth dump-keys names no user")
	}
	// The monitors keep three, one after the other. With any others the answer is not
	// whole, or means something else than thought here: the lowest may be missing.
	slices.Sort(ids)
	if len(ids) != secretsKept || ids[1] != ids[0]+1 || ids[2] != ids[1]+1 {
		return nil, fmt.Errorf("auth dump-keys names the secrets %d for the OSDs, and not %d numbers in a row: no block ends on that", ids, secretsKept)
	}
	st.lowest, st.highest = ids[0], ids[2]
	return st, nil
}

func (c clusterTickets) osds() ([]int, error) {
	out, err := c.mon(map[string]any{"prefix": "osd ls", "format": "json"})
	if err != nil {
		return nil, err
	}
	var ids []int
	if err := json.Unmarshal(out, &ids); err != nil {
		return nil, fmt.Errorf("decoding osd ls: %w", err)
	}
	return ids, nil
}

// askerPrefix begins the name of every asking user.
const askerPrefix = "client.ectobase-fence-ask."

func (c clusterTickets) askers() (string, error) {
	var id int64
	err := c.withConn(func(conn *rados.Conn) (err error) {
		id, err = conn.GetPoolByName(c.pool)
		return err
	})
	if err != nil {
		return "", fmt.Errorf("the id of pool %s: %w", c.pool, err)
	}
	return fmt.Sprintf("%s%d.", askerPrefix, id), nil
}

// The caps of an asking user. An OSD answers the questions only to somebody with
// "allow *", but does not look at the network for them. For objects it does, and
// nobody has an address of 192.0.2.0/24 (RFC 5737): so this key can read and write
// nothing. It can still give the OSDs commands, as changing an option. So it is in
// this process's memory only, and for one pass.
const (
	askerMonCaps = "allow r"
	askerOSDCaps = "allow * network 192.0.2.1/32"
)

func (c clusterTickets) makeAsker(entity string) (asker, error) {
	out, err := c.mon(map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": []string{"mon", askerMonCaps, "osd", askerOSDCaps}, "format": "json"})
	if err != nil {
		return nil, fmt.Errorf("making the asking user: %w", err)
	}
	// The answer holds the key: it is decoded, never logged or returned.
	var users []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 || users[0].Key == "" {
		return nil, errors.New("making the asking user: an answer without a key")
	}
	conn, err := rados.NewConnWithUser(strings.TrimPrefix(entity, "client."))
	if err != nil {
		return nil, err
	}
	err = conn.ReadConfigFile(c.cfg.ConfPath)
	for _, o := range [][2]string{{"keyring", "/dev/null"}, {"key", users[0].Key}, {"rados_mon_op_timeout", "30"}, {"rados_osd_op_timeout", "30"}} {
		if err == nil {
			err = conn.SetConfigOption(o[0], o[1])
		}
	}
	if err == nil {
		err = conn.Connect()
	}
	if err != nil {
		conn.Shutdown()
		return nil, fmt.Errorf("logging in as the asking user: %w", err)
	}
	return radosAsker{conn}, nil
}

type radosAsker struct{ conn *rados.Conn }

func (a radosAsker) close() { a.conn.Shutdown() }

func (a radosAsker) tell(osd int, cmd map[string]any) ([]byte, error) {
	b, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	out, info, err := a.conn.OsdCommand(osd, [][]byte{b})
	if err != nil {
		return nil, fmt.Errorf("%v: %w (%s)", cmd["prefix"], err, strings.TrimSpace(info))
	}
	return out, nil
}

func (a radosAsker) discards(osd int) (bool, error) {
	const name = "osd_discard_disconnected_ops"
	out, err := a.tell(osd, map[string]any{"prefix": "config get", "var": name, "format": "json"})
	if err != nil {
		return false, err
	}
	var v map[string]string
	if err := json.Unmarshal(out, &v); err != nil {
		return false, fmt.Errorf("decoding config get %s: %w", name, err)
	}
	return v[name] == "true", nil
}

func (a radosAsker) connections(osd int) (map[string]bool, error) {
	seen := map[string]bool{}
	// The messenger for the other OSDs takes a client too.
	for _, m := range []string{"client", "cluster"} {
		out, err := a.tell(osd, map[string]any{"prefix": "messenger dump", "msgr": m, "format": "json"})
		if err != nil {
			return nil, err
		}
		of, err := parseConnections(out)
		if err != nil {
			return nil, fmt.Errorf("messenger %s: %w", m, err)
		}
		maps.Copy(seen, of)
	}
	return seen, nil
}

// messengerDump is what an OSD says of its connections. One whose ticket was checked
// has the name of its user, also before the client has stated its address.
type messengerDump struct {
	Messenger struct {
		Connections *[]cephConn `json:"connections"`
		Anonymous   *[]cephConn `json:"anon_conns"`
		Accepting   *[]cephConn `json:"accepting_conns"`
		Deleted     *[]cephConn `json:"deleted_conns"`
	} `json:"messenger"`
}

type cephConn struct {
	Peer cephPeer `json:"peer"`
	// Async has Peer in the list of connections.
	Async struct {
		Peer cephPeer `json:"peer"`
	} `json:"async_connection"`
}

type cephPeer struct {
	Entity *cephEntity `json:"entity_name"`
}

// parseConnections returns the names in every list of an OSD's answer. One that lacks a
// list is no answer.
func parseConnections(out []byte) (map[string]bool, error) {
	var d messengerDump
	if err := json.Unmarshal(out, &d); err != nil {
		return nil, fmt.Errorf("decoding messenger dump: %w", err)
	}
	all := map[string]bool{}
	for _, list := range []*[]cephConn{d.Messenger.Connections, d.Messenger.Anonymous, d.Messenger.Accepting, d.Messenger.Deleted} {
		if list == nil {
			return nil, errors.New("messenger dump lacks a list of connections")
		}
		for _, c := range *list {
			user := cmp.Or(c.Async.Peer.Entity, c.Peer.Entity)
			if user == nil {
				return nil, errors.New("messenger dump has a connection without its user")
			}
			all[user.String()] = true
		}
	}
	return all, nil
}
