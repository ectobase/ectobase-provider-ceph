// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"testing"

	"github.com/ectobase/ectobase/eri/conformance"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
)

// TestConformanceFake runs core's VolumePlugin suite on a fake kernel: the
// node's epoch and bookkeeping rules, everywhere. TestConformance (in the
// VM tests) runs it on krbd.
func TestConformanceFake(t *testing.T) {
	n := fakePlugin(t, t.TempDir(), newFakeKernel(t))
	conformance.VolumePlugin(t, conformance.VolumePluginFixture{
		Dial: eritest.Dialer(eritest.Serve(t, n.Register)),
		NewConnection: func(t *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			return fakeReq(volumeID, attachmentID, 1, active).GetConnection()
		},
	})
}
