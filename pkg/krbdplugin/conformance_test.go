// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"errors"
	"testing"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase/eri/conformance"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
)

// TestConformanceFake runs core's VolumePlugin suite on a fake kernel: the
// node's epoch and bookkeeping rules, and its statements, everywhere.
// TestConformance (in the VM tests) runs it on krbd.
func TestConformanceFake(t *testing.T) {
	k, dir, host := newFakeKernel(t), newStateDir(t), newTestHost(t)
	var conn grpc.ClientConnInterface
	start := func() {
		conn = eritest.Serve(t, host.plugin(t, dir, k).Register)
	}
	start()
	conformance.VolumePlugin(t, conformance.VolumePluginFixture{
		Dial: func(*testing.T) grpc.ClientConnInterface { return conn },
		NewConnection: func(t *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			return fakeReq(volumeID, attachmentID, 1, active).GetConnection()
		},
		Statements: &conformance.StatementFixture{
			Roots: host.cell.Roots, Host: host.incarnation,
			Restart: func(*testing.T) { start() },
			Reboot:  func(*testing.T) { k.reboot(); start() },
			// Without a cached write a flush cannot fail but for a cluster that
			// does not answer.
			FailFlush: func(*testing.T, string) func() {
				k.setProbeErr(errors.New("the cluster does not answer"))
				return func() { k.setProbeErr(nil) }
			},
			CutOff: func(t *testing.T, att string, answered bool) {
				k.refuse(k.idOf(t, att))
				k.dm.setUndrained(dmName(att), !answered)
			},
		},
	})
}
