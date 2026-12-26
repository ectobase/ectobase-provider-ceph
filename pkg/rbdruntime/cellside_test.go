// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// Only a cell publishes, authorizes and promotes. The volumes of the tests are
// delegated to one cell (newReadyVolume, giveCell), and the requests of the
// helpers are that cell's calls. A test about delegation itself makes its own
// (newFreeVolume, newDelegated).

// delegationOf is the delegation of volume id that giveCell makes: the epochs 11
// to 1000.
func delegationOf(id string) *corev1alpha1.Delegation {
	return &corev1alpha1.Delegation{AssignmentUid: "assignment-" + id, CellUid: "cell-1", BaseAttachmentId: "base-" + id, BaseEpoch: 10, UpToEpoch: 1000}
}

// attachmentOf is the cell's attachment of volume id at epoch.
func attachmentOf(id string, epoch int64) string {
	return fmt.Sprintf("%s.%d", delegationOf(id).GetBaseAttachmentId(), epoch)
}

// giveCell delegates volume id to the cell. When the test ends, central ends the
// delegation: like the deletion of the volume after it, that needs every holder
// released or fenced.
func giveCell(t testing.TB, rt *Runtime, id string) {
	t.Helper()
	if _, err := rt.Delegate(context.Background(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: id, Delegation: delegationOf(id)}); err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	t.Cleanup(func() {
		if err := takeBack(rt, id); err != nil && status.Code(err) != codes.NotFound && !errors.Is(err, errClosed) {
			t.Errorf("taking volume %s back from the cell: %v", id, err)
		}
	})
}

// takeBack ends what giveCell began. Then the volume can be deleted.
func takeBack(rt *Runtime, id string) error {
	d := delegationOf(id)
	if rec, err := recordRead(rt, id); err == nil && rec != nil && rec.Tracker != nil && rec.Tracker.Delegation != nil {
		d.UpToEpoch = rec.Tracker.Delegation.UpToEpoch // fabricate moves the range
	}
	_, err := rt.Unpublish(context.Background(), baseRelease(id, d))
	return err
}

// refIn is the delegation of volume id that attachment att belongs to by its name:
// one on record, or giveCell's.
func refIn(rec *record, id, att string) *corev1alpha1.DelegationRef {
	if rec != nil && rec.Tracker != nil {
		if d := rec.Tracker.Delegation; d != nil && strings.HasPrefix(att, d.BaseAttachmentID+".") {
			return &corev1alpha1.DelegationRef{AssignmentUid: d.AssignmentUID, CellUid: d.CellUID}
		}
		if d := rec.Tracker.Prepared; d != nil && strings.HasPrefix(att, d.BaseAttachmentID+".") {
			return &corev1alpha1.DelegationRef{AssignmentUid: d.AssignmentUID, CellUid: d.CellUID}
		}
	}
	return refOf(delegationOf(id))
}

// epochOf is the epoch in the name of a cell's attachment.
func epochOf(att string) int64 {
	epoch, _ := strconv.ParseInt(att[strings.LastIndexByte(att, '.')+1:], 10, 64)
	return epoch
}

// publishReq is the cell's Publish of volume id at epoch.
func publishReq(id string, epoch int64, mode corev1alpha1.GrantMode) *volumeruntimev1alpha1.PublishRequest {
	return &volumeruntimev1alpha1.PublishRequest{AttachmentId: attachmentOf(id, epoch), VolumeId: id, Epoch: epoch, Mode: mode, Delegation: refOf(delegationOf(id))}
}

// promoteReq promotes the cell's attachment at epoch on the binding of bindReq.
func promoteReq(id string, epoch int64) *volumeruntimev1alpha1.PromoteRequest {
	return &volumeruntimev1alpha1.PromoteRequest{AttachmentId: attachmentOf(id, epoch), VolumeId: id, Epoch: epoch, Host: testHost(), BindingRevision: 1, Delegation: refOf(delegationOf(id))}
}

// unpublishReq is the cell's Unpublish at epoch, with the word of the host.
func unpublishReq(id string, epoch int64, signed []*corev1alpha1.SignedStatement) *volumeruntimev1alpha1.UnpublishRequest {
	return &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: attachmentOf(id, epoch), VolumeId: id, Epoch: epoch, Statements: signed, Delegation: refOf(delegationOf(id))}
}

// fenceReq is the cell's Fence of volume id up to an epoch.
func fenceReq(id string, upTo int64, reason string) *volumeruntimev1alpha1.FenceRequest {
	return &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: reason, Delegation: refOf(delegationOf(id))}
}

// cellLog is the log of the tests' providers. A cell is not told what an incident or
// Ceph said (Runtime.answer): cellLog keeps the text of the last call that failed so.
type cellLog struct{}

var lastCellError atomic.Pointer[string]

// whyRefused is the text that the log has for the last refusal a cell got without it.
func whyRefused() string {
	if why := lastCellError.Load(); why != nil {
		return *why
	}
	return ""
}

func (cellLog) Enabled(context.Context, slog.Level) bool { return true }
func (l cellLog) WithAttrs([]slog.Attr) slog.Handler     { return l }
func (l cellLog) WithGroup(string) slog.Handler          { return l }

func (cellLog) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "a cell's call failed" {
		return nil
	}
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "error" {
			why := a.Value.String()
			lastCellError.Store(&why)
		}
		return true
	})
	return nil
}
