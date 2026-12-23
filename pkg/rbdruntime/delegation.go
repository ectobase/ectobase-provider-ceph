// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// Delegation (core.Delegation). Central delegates a range of a volume's epochs
// to a cell, whose provider process then publishes, authorizes, fences and
// unpublishes them itself, also while central is away. Several processes may
// serve one pool: every rule is judged on the volume's record in Ceph, under
// its lock, by subject.Record, and what it answers is saved in the same
// conditional write as the rest of the record (locked.save).

// Delegate records a cell's range of a volume's epochs.
func (r *Runtime) Delegate(ctx context.Context, req *volumeruntimev1alpha1.DelegateRequest) (*volumeruntimev1alpha1.DelegateResponse, error) {
	if !r.cfg.EnableDelegation {
		return r.UnimplementedVolumeRuntimeServer.Delegate(ctx, req)
	}
	ctx, end, ok := r.calls.enter(ctx)
	if !ok {
		return nil, errClosed
	}
	defer end()
	id, d := req.GetVolumeId(), req.GetDelegation()
	if err := validID("volume_id", id); err != nil {
		return nil, err
	}
	if err := subject.ValidateDelegation(d, math.MaxInt64); err != nil {
		return nil, err
	}
	// The longest id the cell may publish names cephx users.
	if err := validID("attachment_id", fmt.Sprintf("%s.%d", d.GetBaseAttachmentId(), d.GetUpToEpoch())); err != nil {
		return nil, err
	}
	err := r.store.withLock(ctx, id, func(l *locked) error {
		rec := l.rec
		if rec == nil {
			return errNoVolume
		}
		if rec.Phase != phaseReady {
			return status.Errorf(codes.FailedPrecondition, "volume %s is %s; only a READY volume can be delegated", id, rec.Phase)
		}
		rc, err := rec.subject(id)
		if err != nil {
			return err
		}
		if err := rc.Delegate(d); err != nil {
			return err
		}
		if !rec.setSubject(rc) {
			return nil
		}
		if err := r.checkObligationLimit(d.GetCellUid()); err != nil {
			return err
		}
		return l.save(rec)
	})
	if errors.Is(err, errNoVolume) {
		return nil, status.Errorf(codes.NotFound, "volume %s not found", id)
	}
	if err != nil {
		return nil, r.grpcError(err)
	}
	r.log.Info("delegated", "volume", id, "cell", d.GetCellUid(), "assignment", d.GetAssignmentUid(), "baseEpoch", d.GetBaseEpoch(), "upToEpoch", d.GetUpToEpoch())
	return &volumeruntimev1alpha1.DelegateResponse{}, nil
}

// reasonDelegationEnded is the reason of the fence obligations that the
// release of a base grant leaves.
const reasonDelegationEnded = "DelegationEnded"

// endDelegation cuts off every holder up to the epoch that rc, the release of
// a base grant, fenced, as a Fence up to it does, and saves the record.
// released are the attachments given up. No obligation of an earlier holder
// goes with it.
func (r *Runtime) endDelegation(ctx context.Context, l *locked, rec *record, rc *subject.Record, id string, released []string) error {
	upTo := rc.State().FencedUpTo
	set := holdersUpTo(rec.Tracker, upTo)
	for _, att := range released {
		set[att] = true
	}
	blocked, err := r.cutOff(r.newFenceBatch(ctx, rec, id, reasonDelegationEnded, upTo), l, rec, set)
	if err != nil {
		return err
	}
	for _, att := range released {
		if a := rec.Attachments[att]; a != nil {
			a.Released = true
		}
	}
	if !rec.setSubject(rc) {
		return nil
	}
	if err := l.save(rec); err != nil {
		return err
	}
	if rec.Phase == phaseReady {
		r.reapImage(ctx, id, func() (string, error) { return imageID(l.ioctx) })
	}
	r.log.Info("the delegation ended", "volume", id, "fencedUpTo", upTo, "holders", slices.Sorted(maps.Keys(set)), "blocklisted", blocked)
	return nil
}

// holdersUpTo are the holders in st at an epoch up to upTo.
func holdersUpTo(st *subject.SubjectState, upTo int64) map[string]bool {
	set := map[string]bool{}
	if st == nil {
		return set
	}
	for att, h := range st.Holders {
		if h.Epoch <= upTo {
			set[att] = true
		}
	}
	return set
}

// callerOwn marks a refusal whose text names nothing but the caller's own
// subjects and hosts, so a cell may read it (answer).
type callerOwn struct{ error }

func (e callerOwn) Unwrap() error { return e.error }

// answer is the error of a call of verb on volume id. A cell (ref) gets its
// code and reason. The text of a failure of Ceph, or of an incident, may name
// other cells' volumes, clients and hosts: a cell gets none of it, and the log
// has it.
func (r *Runtime) answer(verb, id string, ref *corev1alpha1.DelegationRef, err error) error {
	out := r.grpcError(err)
	if ref == nil || errors.As(err, new(callerOwn)) {
		return out
	}
	reason, code := eristatus.Reason(out), status.Code(out)
	var text string
	switch {
	case reason == eristatus.ReasonIntegrityIncident:
		text = "new access is refused while a fence incident of the provider is open"
	case reason == eristatus.ReasonPreviousBindingNotRevoked:
		text = "the credential of the attachment's earlier binding is not revoked yet"
	case reason == eristatus.ReasonProviderNotReady:
		text = "the provider cannot issue the credential now"
	case reason == eristatus.ReasonUnsupported:
		text = "the provider cannot keep the exclusion"
	case reason == "" && (code == codes.Unavailable || code == codes.Internal || code == codes.Unknown):
		text = "the storage cluster did not serve the call; retry"
	default:
		return out
	}
	r.log.Warn("a cell's call failed", "verb", verb, "volume", id, "cell", ref.GetCellUid(), "error", err)
	if reason == "" {
		return status.Error(code, text)
	}
	return eristatus.New(code, reason, "%s", text)
}
