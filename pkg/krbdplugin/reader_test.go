// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Somebody else on the host reads the device of an attachment: a helper that udev
// starts for a new or a changed disk, a monitoring tool. A read of a suspended device
// waits, and whoever reads it has it open.

// TestAReadOfTheSuspendedDevice is answered, with errors, and Unstage goes on.
func TestAReadOfTheSuspendedDevice(t *testing.T) {
	f := newUnstageFixture(t)
	clients, name := f.clients(t), dmName(f.att())
	t.Cleanup(faults.Set("krbdplugin.unstage.suspended", func() error {
		f.k.dm.read(name)
		return nil
	}))
	f.says(t, flushed, true, clients, "of a device that somebody reads")
	if f.k.count() != 0 {
		t.Fatal("the mapping stayed")
	}
}

// TestAReadAfterACrash: a plugin that died with the device suspended lets it run
// again before it waits for its close. No write is thrown away: the outcome of the
// flush is not on record yet.
func TestAReadAfterACrash(t *testing.T) {
	f := newUnstageFixture(t)
	clients, name := f.clients(t), dmName(f.att())
	reset := faults.Set("krbdplugin.unstage.suspended", func() error { return errCrash })
	f.unavailable(t, "that dies")
	reset()
	f.k.dm.read(name)
	f.restart(t)
	t.Cleanup(faults.Set("krbdplugin.unstage.started", func() error {
		if d, _ := f.k.dm.state(name); d.suspended || d.live.Type != "linear" || f.k.dm.did("load error", name) {
			t.Errorf("before the flush the device is %+v", d)
		}
		return nil
	}))
	f.says(t, unsure, true, clients, "after the crash")
}

// TestAnOpenDeviceKeepsItsAttachment: whoever has the drained device open, and does
// not close it, gets errors. The host says nothing before it is closed.
func TestAnOpenDeviceKeepsItsAttachment(t *testing.T) {
	f := newUnstageFixture(t)
	clients, name := f.clients(t), dmName(f.att())
	reset := faults.Set("krbdplugin.unstage.suspended", func() error {
		f.k.dm.setOpen(name, true)
		return nil
	})
	for range 2 {
		f.unavailable(t, "of a device that stays open")
		if d, ok := f.k.dm.state(name); !ok || d.suspended || d.live.Type != "error" || f.k.count() != 1 {
			t.Fatalf("the device is %+v (%v), %d mappings", d, ok, f.k.count())
		}
		f.restart(t)
	}
	reset()
	f.k.dm.setOpen(name, false)
	f.says(t, flushed, true, clients, "once it is closed")
}

// TestNoErrorsWhileARequestIsUnderWay: a cut off client's device that did not drain
// still runs, and its requests are answered by Ceph. Another table would have to wait
// for them, with no end.
func TestNoErrorsWhileARequestIsUnderWay(t *testing.T) {
	f := newUnstageFixture(t)
	clients, name := f.clients(t), dmName(f.att())
	f.k.refuse(f.k.idOf(t, f.att()))
	f.k.dm.setUndrained(name, true)
	reset := faults.Set("krbdplugin.unstage.suspended", func() error {
		f.k.dm.setOpen(name, true)
		return nil
	})
	f.unavailable(t, "while a request has no answer")
	if f.k.dm.did("load error", name) {
		t.Fatal("the running device got another table")
	}
	reset()
	f.k.dm.setOpen(name, false)
	f.says(t, unsure, false, clients, "once it is closed")
}

// rekeyed is req with another key for the same user.
func rekeyed(t *testing.T, req *volumepluginv1alpha1.StageRequest) *volumepluginv1alpha1.StageRequest {
	t.Helper()
	conn, err := rbdconn.Parse(req.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	conn.Key = fakeKey()
	again := proto.CloneOf(req)
	again.Connection = conn.Proto()
	return again
}

// TestAReadWhileTheKeyChanges: a Stage with another key makes the device anew. Who
// opened it meanwhile may be the hypervisor, so nobody gets errors: the device runs
// on as it was, and its writes since are flushed at the end.
func TestAReadWhileTheKeyChanges(t *testing.T) {
	f := newUnstageFixture(t)
	clients, name := f.clients(t), dmName(f.att())
	again := rekeyed(t, f.req)
	reset := faults.Set("krbdplugin.unstage.suspended", func() error {
		f.k.dm.setOpen(name, true)
		return nil
	})
	if _, err := f.n.Stage(t.Context(), again); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Stage with another key: %v, want CONFLICT", err)
	}
	reset()
	if d, ok := f.k.dm.state(name); !ok || d.suspended || d.live.Type != "linear" || f.k.dm.did("load error", name) {
		t.Fatalf("the device that somebody opened is %+v (%v)", d, ok)
	}
	if r := f.record(); r.Drained || r.Ended {
		t.Fatalf("the record says %+v of a device that runs", r)
	}
	f.k.dm.setOpen(name, false)
	before := f.k.flushes
	f.says(t, flushed, true, clients, "at the end")
	if f.k.flushes != before+1 {
		t.Fatalf("%d flushes of a device that ran since the last one", f.k.flushes-before)
	}
}

// TestACrashWhileTheKeyChanges: the same, and the plugin dies once the device is
// drained. The next one lets it run, and does not take the old flush for the last.
func TestACrashWhileTheKeyChanges(t *testing.T) {
	for _, next := range []string{"Unstage", "Stage"} {
		t.Run(next, func(t *testing.T) {
			f := newUnstageFixture(t)
			name := dmName(f.att())
			again := rekeyed(t, f.req)
			f.k.dm.failRemove = errCrash
			if _, err := f.n.Stage(t.Context(), again); status.Code(err) != codes.Unavailable {
				t.Fatalf("Stage that dies: %v", err)
			}
			f.k.dm.failRemove = nil
			f.k.dm.read(name)
			f.restart(t)
			before := f.k.flushes
			if next == "Stage" {
				if _, err := f.n.Stage(t.Context(), again); err != nil {
					t.Fatalf("Stage after the crash: %v", err)
				}
			} else {
				f.says(t, flushed, true, f.record().Clients, "after the crash")
			}
			if f.k.flushes != before+1 {
				t.Fatalf("%d flushes of a device that ran since the last one", f.k.flushes-before)
			}
			if f.k.dm.did("load error", name) {
				t.Fatal("the device of a staging got errors")
			}
		})
	}
}

func (f *targetFixture) unstage(t *testing.T) error {
	t.Helper()
	_, err := f.n.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: f.att(), VolumeId: f.req.GetVolumeId(), Epoch: 2})
	return err
}

// TestUnstageAfterACrashedPromote: the hypervisor still has the target's device open,
// suspended, with the next table loaded. The device runs again on the table it had:
// nobody checked the other one since.
func TestUnstageAfterACrashedPromote(t *testing.T) {
	f := newTargetFixture(t)
	f.stage(t)
	ro, _ := f.mappings(t)
	f.grant()
	reset := faults.Set("krbdplugin.promote.loaded", func() error { return errCrash })
	if err := f.promote(t); err == nil {
		t.Fatal("the Promote did not die")
	}
	reset()
	f.k.dm.setOpen(f.name(), true)
	f.restart(t)
	if err := f.unstage(t); status.Code(err) != codes.Unavailable {
		t.Fatalf("Unstage of the open device: %v, want Unavailable", err)
	}
	f.liveOver(t, ro[0])
	// It is still the hypervisor's to go on with.
	if err := f.promote(t); err != nil {
		t.Fatalf("Promote after an Unstage that found the device in use: %v", err)
	}
	_, rw := f.mappings(t)
	f.liveOver(t, rw[0])
	f.k.dm.setOpen(f.name(), false)
	if err := f.unstage(t); err != nil {
		t.Fatal(err)
	}
}
