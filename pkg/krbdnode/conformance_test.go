// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdnode

import (
	"testing"

	"github.com/ectobase/ectobase/eri/conformance"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
)

// TestConformanceFake runs core's VolumeNode suite on a fake kernel: the
// node's epoch and bookkeeping rules, everywhere. TestConformance (in the
// VM tests) runs it on krbd.
func TestConformanceFake(t *testing.T) {
	n := fakeNode(t, t.TempDir(), newFakeKernel(t))
	conformance.VolumeNode(t, conformance.VolumeNodeFixture{
		Dial: eritest.Dialer(eritest.Serve(t, n.Register)),
		NewConnection: func(t *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			return fakeReq(volumeID, attachmentID, 1, active).GetConnection()
		},
	})
}
