// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/eri/subject"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// How the host lets go of an attachment. Ceph is told nothing by an unmap that
// it could rely on, so the plugin says it, signed: a statement releases the
// attachment without a blocklist entry (rbdruntime, statement.go).
//
// Unstage of a device that a guest may have written, in this order:
//  1. nobody has the device open. Else Unavailable, and nothing has changed. If only
//     devices are left that the host put on it, they are removed first (holders.go);
//  2. Ceph still answers this client: the mapping's header and a block of it
//     (kernel.Probe);
//  3. on record: the attachment ended, and its flush started;
//  4. the flush: the kernel writes back what it cached of the device. krbd has
//     no write cache of its own, and a VMM that opens the device O_DIRECT leaves
//     nothing in the kernel's;
//  5. dm suspends the device, and waits for the answer to every request under
//     way: that is what makes the statement settled;
//  6. on record: how it went. From here on the outcome is final;
//  7. the device is removed, and the mapping unmapped: Ceph's exclusive lock is
//     given back, and the kernel client is gone. Somebody may have opened the device
//     since 1: an error table answers whoever reads it. What the host put on the
//     device since, or on the mapping, is removed before;
//  8. the statement is signed, with the certificate as it is now.
//
// What stands in the way decides the outcome:
//   - Ceph does not answer (2, 4, 5, 7), or a read fails for a reason that is not the
//     client's exclusion (2): the mapping stays, and the call is Unavailable, until
//     that is over. A plugin killed meanwhile goes on after its restart;
//   - Ceph says that the client is blocklisted (2): a Fence cut it off. UNSURE, with
//     the reason CUT_OFF;
//   - the flush fails (4): the kernel drops what it could not write, so no later
//     flush brings it back. UNSURE for good, as with a write cache;
//   - the plugin dies between 3 and 6: UNSURE too, as the kernel reports a failed
//     write once, and that may have been to the dead plugin;
//   - the host restarted since, whatever came before: the plugin forgets with it, and
//     goes by the generation's name. UNSURE, and not settled, with the reason
//     GENERATION_OVER;
//   - the plugin lost its state of this boot: UNSURE, and not settled, whether a
//     device is left or not;
//   - a later epoch of the volume was staged here since: the plugin may have forgotten
//     the attachment (dropOver). UNSURE, and not settled. Nobody needs its word then.
//
// The reason says that nothing is missing but what a crash would have cost. After a
// failed flush, one whose end nobody knows, or a lost or forgotten state, it is not given, and no
// later cut or restart of the plugin changes that: the backend then waits for an
// operator. If the host restarts before anybody asked, it is a crash like any other.
//
// Others on the host read the device too: a helper that udev starts, a monitoring
// tool. A read of a suspended device waits, and its reader has the device open. So
// nothing waits for the close of a suspended device: it runs again first (run), or
// gets the error table. That one only after 6, when nothing of the guest is left to
// write (removeDM).
//
// A device no guest could write, a read-only one or a target's before its
// Promote, has only 1, 7 and 8, and is FLUSHED in any case.

// errRefused: Ceph said that the client is blocklisted. Only that ends the wait
// for its writes: taken for granted, it throws away what could still be flushed.
var errRefused = errors.New("krbdplugin: Ceph has blocklisted the client")

// errUndrained: requests of the device stay without an answer.
var errUndrained = errors.New("krbdplugin: requests of the device are not answered")

// probeGrace is how long the read of step 2 may take before the attachment's end
// is recorded without it.
const probeGrace = 100 * time.Millisecond

// Unstage lets go of an attachment for good, and says how it ended. It succeeds
// for unknown attachments, and removes a device of one, a lost state's.
func (n *Plugin) Unstage(ctx context.Context, req *volumepluginv1alpha1.UnstageRequest) (_ *volumepluginv1alpha1.UnstageResponse, err error) {
	att := req.GetAttachmentId()
	if !rbdconn.ValidID(att) {
		return nil, status.Errorf(codes.InvalidArgument, "attachment_id %q is not a valid id", att)
	}
	st := newSteps()
	defer func() { st.log(n.log, "Unstage", att, err) }()
	unlock, err := n.locks.lock(ctx, "attachment/"+att)
	if err != nil {
		return nil, err
	}
	defer unlock()
	n.mu.Lock()
	rec := n.records[att]
	n.mu.Unlock()
	vol := req.GetVolumeId()
	if rec != nil {
		vol = rec.VolumeID
	}
	if vol != "" {
		unlock, err := n.locks.lock(ctx, "volume/"+vol)
		if err != nil {
			return nil, err
		}
		defer unlock()
	}
	st.done("locks")
	switch rec, err = n.letGo(att, vol, req.GetEpoch(), st); {
	case errors.Is(err, errBusy):
		return nil, status.Errorf(codes.Unavailable, "unstaging %s: its device is still open: %v", att, err)
	case errors.Is(err, errUnverified):
		return nil, status.Errorf(codes.FailedPrecondition, "unstaging %s: %v", att, err)
	case err != nil:
		return nil, status.Errorf(codes.Unavailable, "unstaging %s: %v", att, err)
	}
	n.mu.Lock()
	if rec == nil && n.forgot(vol, req.GetEpoch()) && subject.OfBoot(req.GetHost().GetGeneration(), n.bootID) {
		// Not "never staged", which may be wrong. A backend that published a later epoch
		// needs no word of this one.
		rec = &record{Unsettled: true}
		rec.doubt()
	}
	n.mu.Unlock()
	// Whoever unmapped it, and however: a client that lives has not let go.
	none, err := n.noClientLeft(att)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "unstaging %s: %v", att, err)
	}
	st.done("check")
	signed, err := n.sign(req, vol, rec, none)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "unstaging %s: its device is gone, but the release statement is not signed: %v", att, err)
	}
	st.done("sign")
	return &volumepluginv1alpha1.UnstageResponse{Statement: signed}, nil
}

// letGo ends attachment att of volume vol on this host, and returns its record:
// nil if it was not staged in this boot, or if that is forgotten. The caller holds the
// attachment's and the volume's locks.
func (n *Plugin) letGo(att, vol string, epoch int64, st *steps) (*record, error) {
	n.mu.Lock()
	rec, s, forgot := n.records[att], n.stagings[att], n.forgot(vol, epoch)
	n.mu.Unlock()
	if rec != nil && rec.Never {
		rec = nil
	}
	d := &dmState{Name: dmName(att), UUID: dmUUID(att)}
	if s != nil && s.dm != nil {
		d = s.dm
	}
	info, err := n.verifyDM(d)
	if err != nil {
		return nil, err
	}
	ms, err := n.mappingsOf(att)
	if err != nil {
		return nil, err
	}
	st.done("look")
	here, writer := info.Exists || len(ms) > 0, slices.ContainsFunc(ms, func(m mapping) bool { return !m.ReadOnly })
	if rec == nil {
		if !here && vol == "" {
			return nil, nil
		}
		if !here && forgot {
			return nil, nil // Its epoch is refused already.
		}
		if !here && !n.incomplete {
			err := n.update(func() {
				n.tracker.Tombstone(vol, att)
				n.records[att] = &record{VolumeID: vol, Epoch: epoch, Never: true, Ended: true, Drained: true}
			})
			st.done("save")
			return nil, err
		}
		// The state was lost, or somebody mapped it again. Whether a flush failed before, which clients there
		// were, and whether they had an answer to everything: nobody knows.
		n.log.Warn("the plugin has no record of an attachment that it may have staged", "attachment", att, "volume", vol, "device", here)
		rec = &record{VolumeID: vol, Epoch: epoch, Writable: writer, Unsettled: true}
		rec.doubt()
	}
	ended := func(change func()) error {
		return n.update(func() {
			if vol != "" {
				n.tracker.Tombstone(vol, att)
			}
			n.records[att], rec.Ended = rec, true
			rec.addClients(ms)
			change()
		})
	}
	if !rec.Ended || !rec.Drained {
		// A call before this one got no further than a suspend.
		if err := n.run(d, rec); err != nil {
			return nil, err
		}
		st.done("look")
	}
	switch {
	case rec.Writable && !rec.Drained && !writer:
		// Unmapped by hand, by force maybe.
		n.log.Warn("the mapping of an attachment is gone, and the plugin did not remove it", "attachment", att, "volume", vol)
		if err := ended(func() { rec.doubt(); rec.Unsettled, rec.Drained = true, true }); err != nil {
			return nil, err
		}
		st.done("save")
	case rec.Writable && !rec.Drained && info.Exists:
		if err := n.drain(att, d, rec, ms, true, ended, st); err != nil {
			return nil, err
		}
	case !rec.Ended || !rec.Drained:
		// Nothing to flush: it is read-only, a target before its Promote, a mapping
		// whose Stage never answered, or drained already.
		if err := n.waitClosed(att, d, true, st); err != nil {
			return nil, err
		}
		if err := ended(func() { rec.Drained = true }); err != nil {
			return nil, err
		}
		st.done("save")
	}
	if err := n.removeDevices(att, d, st); err != nil {
		return nil, err
	}
	// Not saved now: a plugin that starts with the staging still in its state
	// finds the record final, and no device.
	n.mu.Lock()
	delete(n.stagings, att)
	n.mu.Unlock()
	st.done("save")
	if here {
		n.log.Info("let go of the attachment", "attachment", att, "volume", vol, "clients", rec.Clients, "unsure", rec.Unsure, "unsettled", rec.Unsettled)
	}
	return rec, nil
}

// run lets the dm device d of the record rec run again if it is suspended, on the
// table it has. Whoever has it open may write from then on, so the record says first
// that the device is not drained.
func (n *Plugin) run(d *dmState, rec *record) error {
	info, err := n.verifyDM(d)
	if err != nil || !info.Suspended {
		return err
	}
	if rec.Drained {
		if err := n.update(func() { rec.Flush, rec.Drained = "", false }); err != nil {
			return err
		}
	}
	if info.Active && info.Inactive {
		// The next table of a Promote that died. Nobody checked it since.
		if err := n.dm.Clear(d.Name); err != nil {
			return err
		}
	}
	return n.dm.Resume(d.Name)
}

// drain flushes the dm device d of a staging that a guest may have written, and
// waits until every request of it is answered (steps 1 to 6 above). d runs. save
// saves the record with a change. ending: the attachment ends; else its device is
// only made anew.
func (n *Plugin) drain(att string, d *dmState, rec *record, ms []mapping, ending bool, save func(change func()) error, st *steps) error {
	flush := func() error {
		return n.await(flushKey(att), n.opts.drainTimeout, func() error { return n.k.Flush(n.dm.Path(d.Name)) })
	}
	n.mu.Lock()
	earlier := n.inKernel[flushKey(att)] != nil
	n.mu.Unlock()
	if earlier {
		// A call before this one gave up on it, and it still has the device open. Its
		// failure is told once; its success says nothing of what was written since.
		if err := flush(); errors.Is(err, errNoAnswer) {
			return fmt.Errorf("flushing %s: %w", d.Name, err)
		} else if err != nil {
			n.log.Error("flushing the device: writes the guest was told are done may be missing", "device", d.Name, "error", err)
			if err := n.update(rec.doubt); err != nil {
				return err
			}
		}
		st.done("flush")
	}
	if err := n.waitClosed(att, d, ending, st); err != nil {
		return err
	}
	refused := false
	if ending {
		err := n.probe(att, ms, func() error { return save(func() {}) })
		if refused = errors.Is(err, errRefused); err != nil && !refused {
			return errors.Join(err, save(func() {}))
		}
		st.done("probe")
	}
	if err := save(func() { rec.Flush, rec.Unsure, rec.CutOff = flushStarted, rec.Unsure || refused, rec.CutOff || refused }); err != nil {
		return err
	}
	st.done("save")
	if err := faults.Hit("krbdplugin.unstage.started"); err != nil {
		return err
	}
	failed := flush()
	if errors.Is(failed, errNoAnswer) && !refused {
		return fmt.Errorf("flushing %s: %w", d.Name, failed) // the record says that its outcome is not known
	}
	if failed != nil {
		n.log.Error("flushing the device: writes the guest was told are done may be missing", "device", d.Name, "error", failed)
	}
	flushed := func() {
		rec.Flush = flushDone
		if failed != nil && !refused {
			// Also if the client was cut off since the probe: which came first,
			// nobody can tell.
			rec.doubt()
		}
	}
	st.done("flush")
	undrained := n.dm.Suspend(d.Name, n.opts.drainTimeout)
	if undrained != nil && (!refused || !errors.Is(undrained, errUndrained)) {
		return errors.Join(undrained, save(flushed))
	}
	st.done("suspend")
	if err := faults.Hit("krbdplugin.unstage.suspended"); err != nil {
		return err
	}
	if err := save(func() {
		flushed()
		rec.Drained, rec.Unsettled = true, rec.Unsettled || undrained != nil
	}); err != nil {
		return err
	}
	st.done("save")
	return nil
}

// flushKey is the await key of attachment att's flush.
func flushKey(att string) string { return "flush/" + att }

// probe asks Ceph for a block of the read-write mapping in ms of attachment att:
// errRefused if the client is blocklisted. slow is called once if
// that takes long.
func (n *Plugin) probe(att string, ms []mapping, slow func() error) error {
	i := slices.IndexFunc(ms, func(m mapping) bool { return !m.ReadOnly })
	if i < 0 {
		return fmt.Errorf("%w: it has no read-write mapping", errUnverified)
	}
	ask := func() error { return n.k.Probe(ms[i].ID) }
	err := n.await("probe/"+att, probeGrace, ask)
	if !errors.Is(err, errNoAnswer) {
		return err
	}
	if err := slow(); err != nil {
		return err
	}
	return n.await("probe/"+att, n.opts.drainTimeout, ask)
}

// waitClosed waits until nobody has the dm device d of attachment att open. udev looks
// at a new device for a moment, so it waits for busyGrace before it is errBusy.
//
// ending: the VM is over. Once only devices on d have it open, not the hypervisor, they
// are removed. The host may put them there again when somebody closes d: so again and
// again, until d is closed. Not while d is suspended: whoever reads such a device waits,
// and has it open.
func (n *Plugin) waitClosed(att string, d *dmState, ending bool, st *steps) error {
	for deadline := time.Now().Add(n.opts.busyGrace); ; time.Sleep(10 * time.Millisecond) {
		info, err := n.verifyDM(d)
		if err != nil {
			return err
		}
		if info.OpenCount == 0 {
			st.done("close")
			return nil
		}
		st.inUse("close")
		dev := dmDevice(info.Dev)
		hs, err := n.blocks.holders(dev)
		if err != nil {
			return err
		}
		// Counted again: one of hs may be newer than the first count.
		again, err := n.dm.Info(d.Name)
		if err != nil {
			return err
		}
		var stays []string
		if ending && !info.Suspended && again.OpenCount == info.OpenCount && info.OpenCount <= len(hs) {
			stays = n.foreign(dev, att, d)
			// At once, before the host puts them there again.
			if info, err := n.dm.Info(d.Name); err != nil || info.OpenCount == 0 {
				st.done("close")
				return err
			}
		}
		if time.Now().After(deadline) {
			return n.busy(dev, stays)
		}
	}
}

// removeDevices removes the dm device d, every mapping of attachment att's users
// and its held key; errBusy while one is open. The clients are on record before
// they are gone.
func (n *Plugin) removeDevices(att string, d *dmState, st *steps) error {
	info, err := n.verifyDM(d)
	if err != nil {
		return err
	}
	if info.Exists {
		if err := n.removeDM(att, d, st); err != nil {
			return err
		}
		if err := n.dm.RemoveNode(d.Name, info.Dev); err != nil {
			return err
		}
	}
	st.done("remove")
	if err := faults.Hit("krbdplugin.unstage.removed"); err != nil {
		return err
	}
	// The client gives its lock back. Ceph answered before, and may not now.
	if err := n.await("unmap/"+att, 2*n.opts.busyGrace+n.opts.drainTimeout, func() error {
		return n.inCall(att, func() error { return n.unmapAll(att, st) })
	}); err != nil {
		return err
	}
	st.done("unmap")
	return n.k.DropKey(n.heldKey(att))
}

// removeDM removes the dm device d of attachment att: errBusy while somebody has it
// open. If the attachment ended, and its device is drained, whoever reads the
// suspended device gets errors, and can close it.
//
// Any other device keeps its table. One of a staging may be the hypervisor's again.
// And if it runs, a request may be under way: it is answered as it is, and another
// table would wait for it with no end.
func (n *Plugin) removeDM(att string, d *dmState, st *steps) error {
	n.mu.Lock()
	rec := n.records[att]
	over := rec != nil && rec.Ended && rec.Drained
	n.mu.Unlock()
	var stays []string
	for deadline := time.Now().Add(n.opts.busyGrace); ; {
		if err := n.dm.Remove(d.Name); !errors.Is(err, errBusy) {
			return err
		}
		st.inUse("remove")
		info, err := n.verifyDM(d)
		if err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return n.busy(dmDevice(info.Dev), stays)
		}
		time.Sleep(10 * time.Millisecond)
		switch {
		case !over:
		case info.Suspended:
			if err := n.errorTable(d, info); err != nil {
				return err
			}
		default:
			stays = n.foreign(dmDevice(info.Dev), att, d)
		}
	}
}

// unmapAll removes the mappings of attachment att's users.
func (n *Plugin) unmapAll(att string, st *steps) error {
	ms, err := n.mappingsOf(att)
	if err != nil {
		return err
	}
	if err := n.recordClients(att, ms); err != nil {
		return err
	}
	for _, m := range ms {
		if err := n.unmap(att, m.ID, st); err != nil {
			return fmt.Errorf("unmapping %s: %w", n.k.Device(m.ID), err)
		}
		n.log.Info("unmapped", "attachment", att, "device", n.k.Device(m.ID), "client", m.ClientAddr, "readOnly", m.ReadOnly)
	}
	return nil
}

// unmap removes the mapping id of attachment att, and before it, if the attachment ended,
// what the host put on it.
func (n *Plugin) unmap(att string, id int, st *steps) error {
	n.mu.Lock()
	rec := n.records[att]
	over := rec != nil && rec.Ended
	n.mu.Unlock()
	dev := filepath.Base(n.k.Device(id))
	var stays []string
	err := n.k.Unmap(id, func() {
		st.inUse("unmap")
		if over {
			stays = n.foreign(dev, att, &dmState{Name: dmName(att), UUID: dmUUID(att)})
		}
	})
	if errors.Is(err, errBusy) {
		return n.busy(dev, stays)
	}
	return err
}

// errorTable gives the dm device d an error table: every request of it that waits, and
// each later one, fails. If d is not suspended, that waits for the requests under way.
func (n *Plugin) errorTable(d *dmState, info dmInfo) error {
	length := d.Sectors
	if live, ok, err := n.dm.Table(d.Name, false); err != nil {
		return err
	} else if ok {
		length = live.Length
	}
	if info.Inactive {
		if err := n.dm.Clear(d.Name); err != nil {
			return err
		}
	}
	if err := n.dm.Load(d.Name, errorTable(length)); err != nil {
		return err
	}
	return n.dm.Resume(d.Name)
}

// mappingsOf are the mappings of attachment att's users.
func (n *Plugin) mappingsOf(att string) ([]mapping, error) {
	ms, err := n.k.Mappings()
	return slices.DeleteFunc(ms, func(m mapping) bool { return !m.ofAttachment(att) }), err
}

// addClients puts the clients of ms on record.
func (r *record) addClients(ms []mapping) {
	for _, m := range ms {
		if c, err := rbdconn.ClientName(m.ClientAddr); err == nil && !slices.Contains(r.Clients, c) {
			r.Clients = append(r.Clients, c)
		}
	}
}

// recordClients puts the clients of ms on attachment att's record, if it has one,
// and saves it if one is new.
func (n *Plugin) recordClients(att string, ms []mapping) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	rec := n.records[att]
	if rec == nil {
		return nil
	}
	before := len(rec.Clients)
	rec.addClients(ms)
	if len(rec.Clients) == before {
		return nil
	}
	return n.persist()
}

// reason is why rec is unsure, if that is all there is to it.
func (r *record) reason() corev1alpha1.UnsureReason {
	if r.CutOff && !r.Failed {
		return corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF
	}
	return corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED
}

// sign makes the statement of what the record rec of attachment req names says;
// none without a certificate, or for a request that names no host or binding.
// noneLeft: the kernel has no client of the attachment (noClientLeft).
func (n *Plugin) sign(req *volumepluginv1alpha1.UnstageRequest, vol string, rec *record, noneLeft bool) (*corev1alpha1.SignedStatement, error) {
	if n.opts.CertFile == "" || req.GetHost() == nil || req.GetBindingRevision() == 0 || vol == "" {
		return nil, nil
	}
	st := &corev1alpha1.ReleaseStatement{VolumeId: vol, AttachmentId: req.GetAttachmentId(), Epoch: req.GetEpoch(), BindingRevision: req.GetBindingRevision(),
		Host: req.GetHost(), BootId: n.bootID, Outcome: corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED, Settled: true}
	if rec != nil {
		st.Outcome, st.Clients, st.Settled = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED, rec.Clients, !rec.Unsettled
		// Also of one that a failed Stage made, whose name nobody told the plugin.
		// Without a record there was no Stage: a client that the backend saw
		// contradicts that.
		st.NoClientLeft = noneLeft
		if rec.Unsure {
			st.Outcome, st.UnsureReason = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE, rec.reason()
		}
		if rec.Generation != "" && rec.Generation != st.GetHost().GetGeneration() {
			// What it was staged under, whatever the caller says.
			st.Host = proto.CloneOf(st.GetHost())
			st.Host.Generation = rec.Generation
		}
	} else if !subject.OfBoot(st.GetHost().GetGeneration(), n.bootID) {
		// Of that boot the plugin knows nothing, so it calls nothing clean.
		st.Outcome, st.Settled = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE, false
		st.UnsureReason = corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER
	}
	// Read each time: the Secret's files change when the certificate is renewed.
	cert, err := os.ReadFile(n.opts.CertFile)
	if err != nil {
		return nil, err
	}
	key, err := os.ReadFile(n.opts.KeyFile)
	if err != nil {
		return nil, err
	}
	signer, err := statement.NewSigner(cert, key)
	if err != nil {
		return nil, err
	}
	return signer.Sign(st)
}
