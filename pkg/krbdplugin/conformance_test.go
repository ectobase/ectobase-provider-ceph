// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"errors"
	"sync"
	"syscall"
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
	k, dir, host := newFakeKernel(t), t.TempDir(), newTestHost(t)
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
		HoldStage: func(*testing.T, string) (<-chan struct{}, func()) {
			held := &heldMap{arrived: make(chan struct{}), answer: make(chan struct{})}
			k.set(func() { k.mapHang = held })
			return held.arrived, sync.OnceFunc(func() { k.set(func() { k.mapHang = nil }); close(held.answer) })
		},
		BootID:      func(t *testing.T) string { id, _ := k.bootID(); return id },
		LoseRecords: func(t *testing.T) func() { return loseRecords(t, dir, start) },
		Statements: &conformance.StatementFixture{
			Roots: host.cell.Roots, Host: host.incarnation,
			Restart: func(*testing.T) { start() },
			Reboot:  func(*testing.T) { k.reboot(); start() },
			// Before the flush: a cluster that does not answer. The plugin keeps
			// the device, and tries again.
			FailFlush: func(*testing.T, string) func() {
				k.setProbeErr(errors.New("the cluster does not answer"))
				return func() { k.setProbeErr(nil) }
			},
			// What the kernel could not write back is gone.
			LoseFlush: func(*testing.T, string) func() {
				k.set(func() { k.flushErr = syscall.EIO })
				return func() { k.set(func() { k.flushErr = nil }) }
			},
			// Unstage gives up on it.
			HangFlush: func(*testing.T, string) (<-chan struct{}, func()) {
				answer := make(chan struct{})
				k.set(func() { k.flushHang = answer })
				return nil, sync.OnceFunc(func() { close(answer); k.set(func() { k.flushHang = nil }) })
			},
			CutOff: func(t *testing.T, att string, answered bool) {
				k.refuse(k.idOf(t, att))
				k.dm.setUndrained(dmName(att), !answered)
			},
		},
	})
}
