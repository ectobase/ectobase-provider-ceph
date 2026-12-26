// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package eritest

import (
	"context"
	"fmt"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// Only a cell publishes, authorizes and promotes: Delegate gives it a volume, and
// the requests below are that cell's calls.

// delegation has the epochs 11 to 1000 of volume vol.
func delegation(vol string) *corev1alpha1.Delegation {
	return &corev1alpha1.Delegation{AssignmentUid: "assignment-" + vol, CellUid: "cell-uid", BaseAttachmentId: "base-" + vol, BaseEpoch: 10, UpToEpoch: 1000}
}

func ref(vol string) *corev1alpha1.DelegationRef {
	d := delegation(vol)
	return &corev1alpha1.DelegationRef{AssignmentUid: d.GetAssignmentUid(), CellUid: d.GetCellUid()}
}

// Delegate gives vol, which is READY, to the cell.
func Delegate(ctx context.Context, vr volumeruntimev1alpha1.VolumeRuntimeClient, vol string) error {
	_, err := vr.Delegate(ctx, &volumeruntimev1alpha1.DelegateRequest{VolumeId: vol, Delegation: delegation(vol)})
	return err
}

// TakeBack ends what Delegate began, once every holder is released or fenced. Then
// vol can be deleted.
func TakeBack(ctx context.Context, vr volumeruntimev1alpha1.VolumeRuntimeClient, vol string) error {
	d := delegation(vol)
	_, err := vr.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: d.GetBaseAttachmentId(), VolumeId: vol, Epoch: d.GetBaseEpoch(),
		EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: d.GetAssignmentUid(), UpToEpoch: d.GetUpToEpoch()}})
	return err
}

// Attachment is the cell's attachment of vol at epoch.
func Attachment(vol string, epoch int64) string {
	return fmt.Sprintf("%s.%d", delegation(vol).GetBaseAttachmentId(), epoch)
}

// Publish publishes vol at epoch.
func Publish(vol string, epoch int64, mode corev1alpha1.GrantMode) *volumeruntimev1alpha1.PublishRequest {
	return &volumeruntimev1alpha1.PublishRequest{AttachmentId: Attachment(vol, epoch), VolumeId: vol, Epoch: epoch, Mode: mode, Delegation: ref(vol)}
}

// Promote promotes the attachment of vol at epoch on the binding of Bind.
func Promote(vol string, epoch int64, host string) *volumeruntimev1alpha1.PromoteRequest {
	return &volumeruntimev1alpha1.PromoteRequest{AttachmentId: Attachment(vol, epoch), VolumeId: vol, Epoch: epoch,
		Host: Incarnation(host), BindingRevision: 1, Delegation: ref(vol)}
}

// Unpublish releases the attachment of vol at epoch, on what its host said.
func Unpublish(vol string, epoch int64, said ...*corev1alpha1.SignedStatement) *volumeruntimev1alpha1.UnpublishRequest {
	return &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: Attachment(vol, epoch), VolumeId: vol, Epoch: epoch, Statements: said, Delegation: ref(vol)}
}

// Fence cuts off every holder of vol up to an epoch.
func Fence(vol string, upTo int64, reason string) *volumeruntimev1alpha1.FenceRequest {
	return &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: upTo, Reason: reason, Delegation: ref(vol)}
}
