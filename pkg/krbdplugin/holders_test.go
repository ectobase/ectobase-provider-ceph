// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// The host puts devices of its own on a guest's disk (holders.go).

// TestClear: what goes, in which order, and what stays. The attachment has rbd0, with
// partitions, and dm-0 on it.
func TestClear(t *testing.T) {
	type on struct {
		dev, name, uuid string
		below           []string
	}
	for what, c := range map[string]struct {
		put  []on
		open string // the name of one that is open
		// cache is the name of one that is a cache.
		cache string
		// The names that go, in this order, and what is said of those that stay.
		gone  []string
		stays []string
	}{
		"nothing": {},
		"maps of the partitions": {
			put:  []on{{"dm-1", "p1", "part1-x", []string{"dm-0"}}, {"dm-2", "p2", "part2-x", []string{"dm-0"}}},
			gone: []string{"p1", "p2"},
		},
		"a volume group in a map, the topmost first": {
			put:  []on{{"dm-1", "p1", "part1-x", []string{"dm-0"}}, {"dm-2", "vg-root", "LVM-1", []string{"dm-1"}}},
			gone: []string{"vg-root", "p1"},
		},
		"a volume group in a partition of the kernel": {
			put:  []on{{"dm-1", "vg-root", "LVM-1", []string{"rbd0p2"}}},
			gone: []string{"vg-root"},
		},
		"a mirror on two partitions": {
			put:  []on{{"dm-1", "m0", "LVM-1", []string{"rbd0p1"}}, {"dm-2", "m1", "LVM-2", []string{"rbd0p2"}}, {"dm-3", "vg-root", "LVM-3", []string{"dm-1", "dm-2"}}},
			gone: []string{"vg-root", "m0", "m1"},
		},
		"without a UUID": {
			put:  []on{{"dm-1", "map", "", []string{"dm-0"}}},
			gone: []string{"map"},
		},
		"also on a disk of the host": {
			put:   []on{{"dm-1", "vg-root", "LVM-1", []string{"dm-0", "sda2"}}},
			stays: []string{`dm-1 "vg-root", which is also on sda2`},
		},
		"on a map, and on a disk of the host": {
			put:   []on{{"dm-1", "p1", "part1-x", []string{"dm-0"}}, {"dm-2", "vg-root", "LVM-1", []string{"dm-1", "sda2"}}, {"dm-3", "vg-home", "LVM-2", []string{"dm-1"}}},
			gone:  []string{"vg-home"},
			stays: []string{`dm-2 "vg-root", which is also on sda2`},
		},
		"also on the disk of another attachment": {
			put:   []on{{"dm-1", "vg-root", "LVM-1", []string{"rbd0", "rbd1"}}},
			stays: []string{`dm-1 "vg-root", which is also on rbd1`},
		},
		"open": {
			put:   []on{{"dm-1", "p1", "part1-x", []string{"dm-0"}}, {"dm-2", "vg-root", "LVM-1", []string{"dm-1"}}, {"dm-3", "vg-home", "LVM-2", []string{"dm-1"}}},
			open:  "vg-root",
			gone:  []string{"vg-home"},
			stays: []string{`dm-2 "vg-root", which is open`},
		},
		"a volume on a cache": {
			put:   []on{{"dm-1", "meta", "LVM-1", []string{"dm-0"}}, {"dm-2", "cache", "LVM-2", []string{"dm-1", "dm-0"}}, {"dm-3", "vg-root", "LVM-3", []string{"dm-2"}}},
			cache: "cache",
			gone:  []string{"vg-root"},
			stays: []string{`dm-2 "cache", which is of type cache`},
		},
		"a RAID": {
			put:   []on{{"md127", "", "", []string{"rbd0p1"}}},
			stays: []string{"md127, which is not of device-mapper"},
		},
		"a volume group on a RAID": {
			put:   []on{{"md127", "", "", []string{"rbd0p1"}}, {"dm-1", "vg-root", "LVM-1", []string{"md127"}}},
			gone:  []string{"vg-root"},
			stays: []string{"md127, which is not of device-mapper"},
		},
	} {
		t.Run(what, func(t *testing.T) {
			k := newFakeKernel(t)
			k.addDisk(t, "rbd0", "rbd0p1", "rbd0p2")
			k.addDisk(t, "sda", "sda2")
			k.putOn(t, "dm-0", "ectobase-a", "ectobase-krbd-a", "rbd0")
			for _, p := range c.put {
				k.putOn(t, p.dev, p.name, p.uuid, p.below...)
			}
			k.dm.setOpen(c.open, true)
			if d := k.dm.devs[c.cache]; d != nil {
				d.target = "cache"
			}
			b := &blockDevs{sys: k.sys(), dm: k.dm, remove: func(_ string, call func() error) error { return call() }}
			var stays []string
			for _, dev := range []string{"dm-0", "rbd0"} {
				for _, s := range b.clear(dev, []string{"rbd0", "dm-0"}) {
					if !slices.Contains(stays, s) {
						stays = append(stays, s)
					}
				}
			}
			var gone []string
			for _, call := range k.dm.calls {
				name := strings.TrimPrefix(call, "remove ")
				if _, there := k.dm.state(name); !there {
					gone = append(gone, name)
				}
			}
			if !slices.Equal(gone, c.gone) || !slices.Equal(stays, c.stays) {
				t.Errorf("gone %q, stays %q; want %q and %q", gone, stays, c.gone, c.stays)
			}
			if _, there := k.dm.state("ectobase-a"); !there {
				t.Error("the attachment's own device is gone")
			}
		})
	}
}

// TestClearOfANumberUsedAgain: between the look at a device and its removal, its number
// becomes another device's. That one stays.
func TestClearOfANumberUsedAgain(t *testing.T) {
	k := newFakeKernel(t)
	k.putOn(t, "dm-1", "p1", "part1-x", "dm-0")
	k.putOn(t, "dm-2", "vg-root", "LVM-1", "dm-1")
	b := &blockDevs{sys: k.sys(), dm: k.dm}
	b.remove = func(_ string, call func() error) error {
		err := call()
		if _, there := k.dm.state("vg-root"); !there { // The one above dm-1 went.
			if err := k.dm.Remove("p1"); err != nil {
				t.Fatal(err)
			}
			k.putOn(t, "dm-1", "hosts", "LVM-9", "sda")
		}
		return err
	}
	if stays := b.clear("dm-0", []string{"dm-0"}); len(stays) != 0 {
		t.Errorf("%q stays", stays)
	}
	if _, there := k.dm.state("hosts"); !there {
		t.Error("the host's device is gone")
	}
}

// own is the name in /sys of f's dm device, its mapping is rbd0.
func (f *unstageFixture) own(t *testing.T) string {
	t.Helper()
	info, err := f.k.dm.Info(dmName(f.att()))
	if err != nil || !info.Exists {
		t.Fatal(info, err)
	}
	return dmDevice(info.Dev)
}

func (f *unstageFixture) stays(t *testing.T, name string) {
	t.Helper()
	if _, there := f.k.dm.state(name); !there {
		t.Errorf("%s is gone", name)
	}
}

// TestUnstageRemovesWhatTheHostPutOnTheDisk, on the device and on the mapping below it.
func TestUnstageRemovesWhatTheHostPutOnTheDisk(t *testing.T) {
	f := newUnstageFixture(t)
	f.k.addDisk(t, "rbd0", "rbd0p1")
	f.k.putOn(t, "dm-101", "p1", "part1-x", f.own(t))
	f.k.putOn(t, "dm-102", "vg-root", "LVM-1", "dm-101")
	f.k.putOn(t, "dm-103", "vg-home", "LVM-2", "rbd0p1")
	clients := f.clients(t)
	t.Cleanup(faults.Set("krbdplugin.unstage.started", func() error {
		if f.k.dm.did("remove", "p1") != true || f.k.carries(f.own(t)) {
			t.Error("the flush began with a device of the host on the disk")
		}
		return nil
	}))
	f.says(t, flushed, true, clients, "of a disk that the host uses")
	if f.k.count() != 0 {
		t.Error("the mapping stayed")
	}
}

// TestTheHostsDevicesStayWhileTheVMRuns: the hypervisor has the device open, so nothing
// changes.
func TestTheHostsDevicesStayWhileTheVMRuns(t *testing.T) {
	f := newUnstageFixture(t)
	f.k.putOn(t, "dm-101", "p1", "part1-x", f.own(t))
	f.k.putOn(t, "dm-102", "vg-home", "LVM-2", "rbd0")
	f.k.dm.setOpen(dmName(f.att()), true)
	f.unavailable(t, "while the VM runs")
	f.stays(t, "p1")
	f.stays(t, "vg-home")
	if f.record().Ended {
		t.Error("the attachment ended")
	}
}

// lateMap puts a device on the disk right after the first look at who has it open.
type lateMap struct {
	devMapper
	put func()
}

func (m lateMap) Info(name string) (dmInfo, error) {
	info, err := m.devMapper.Info(name)
	m.put()
	return info, err
}

// TestADeviceThatComesWhileTheVMRuns: it is not taken for the one that has the disk open.
func TestADeviceThatComesWhileTheVMRuns(t *testing.T) {
	f := newUnstageFixture(t)
	own := f.own(t)
	f.k.dm.setOpen(dmName(f.att()), true)
	info, err := f.n.dm.Info(dmName(f.att()))
	if err != nil {
		t.Fatal(err)
	}
	f.n.dm = lateMap{f.k.dm, sync.OnceFunc(func() { f.k.putOn(t, "dm-101", "p1", "part1-x", own) })}
	if err := f.n.waitClosed(f.att(), &dmState{Name: dmName(f.att()), UUID: info.UUID}, true, nil); !errors.Is(err, errBusy) {
		t.Fatalf("%v, want errBusy", err)
	}
	f.stays(t, "p1")
}

// TestADeviceThatComesAfterTheSuspend: the host puts it there while Unstage lets go.
// It gets errors, and goes. Not before: a removal would wait for the suspended device.
func TestADeviceThatComesAfterTheSuspend(t *testing.T) {
	for _, restarted := range []bool{false, true} {
		f := newUnstageFixture(t)
		clients, own := f.clients(t), f.own(t)
		reset := faults.Set("krbdplugin.unstage.suspended", func() error {
			f.k.putOn(t, "dm-101", "p1", "part1-x", own)
			return nil
		})
		if restarted {
			f.k.dm.failRemove = errCrash
			f.unavailable(t, "that dies")
			f.k.dm.failRemove = nil
			f.restart(t)
		}
		f.says(t, flushed, true, clients, "with a new device on it")
		reset()
		calls := f.k.dm.calls
		if e, r := slices.Index(calls, "resume "+dmName(f.att())), slices.Index(calls, "remove p1"); e < 0 || r < e {
			t.Errorf("restarted %v: the calls are %q: want the removal after the errors", restarted, calls)
		}
	}
}

// TestAfterACrashTheHostsDevicesGo: the plugin died with the device suspended. The next
// one lets it run, and only then removes what is on it.
func TestAfterACrashTheHostsDevicesGo(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	reset := faults.Set("krbdplugin.unstage.suspended", func() error { return errCrash })
	f.unavailable(t, "that dies")
	reset()
	f.k.putOn(t, "dm-101", "p1", "part1-x", f.own(t))
	f.restart(t)
	f.says(t, unsure, true, clients, "after the crash")
}

// TestAMappingThatTheHostUses: the device is gone, and the plugin with it. What is on the
// mapping keeps it only as long as somebody uses that.
func TestAMappingThatTheHostUses(t *testing.T) {
	f := newUnstageFixture(t)
	clients := f.clients(t)
	f.k.putOn(t, "dm-101", "vg-root", "LVM-1", "rbd0")
	f.k.dm.setOpen("vg-root", true)
	for range 2 {
		if _, err := f.unstage(t); err == nil || !strings.Contains(err.Error(), `dm-101 "vg-root", which is open`) {
			t.Fatalf("Unstage: %v, want one that names what holds the disk", err)
		}
		if _, there := f.k.dm.state(dmName(f.att())); there || f.k.count() != 1 {
			t.Fatal("the device is still there, or the mapping is not")
		}
		f.restart(t)
	}
	f.k.dm.setOpen("vg-root", false)
	f.says(t, flushed, true, clients, "once it is closed")
}

// TestADeviceThatIsAlsoOnAnotherDisk is the host's to remove.
func TestADeviceThatIsAlsoOnAnotherDisk(t *testing.T) {
	for _, below := range []string{"the device", "the mapping"} {
		t.Run(below, func(t *testing.T) {
			f := newUnstageFixture(t)
			clients, dev := f.clients(t), "rbd0"
			if below == "the device" {
				dev = f.own(t)
			}
			f.k.putOn(t, "dm-101", "vg-root", "LVM-1", dev, "sda")
			if _, err := f.unstage(t); err == nil || !strings.Contains(err.Error(), `dm-101 "vg-root", which is also on sda`) {
				t.Fatalf("Unstage: %v, want one that names what holds the disk", err)
			}
			f.stays(t, "vg-root")
			if err := f.k.dm.Remove("vg-root"); err != nil {
				t.Fatal(err)
			}
			f.says(t, flushed, true, clients, "once it is gone")
		})
	}
}

// TestTargetTypes reads the kernel's answer with several targets.
func TestTargetTypes(t *testing.T) {
	var data []byte
	for _, target := range []struct{ kind, params string }{{"linear", "8:0 0"}, {"striped", "2 128 8:0 0 8:16 0"}} {
		spec := make([]byte, dmSpecSize+32)
		copy(spec[24:], target.kind)
		copy(spec[dmSpecSize:], target.params)
		binary.LittleEndian.PutUint32(spec[20:], uint32(len(data)+len(spec)))
		data = append(data, spec...)
	}
	if types, err := targetTypes(data, 2); err != nil || !slices.Equal(types, []string{"linear", "striped"}) {
		t.Errorf("%q, %v", types, err)
	}
	if types, err := targetTypes(data, 3); err == nil {
		t.Errorf("%q of an answer that is too short", types)
	}
}

// TestARemovalByUUID: the kernel takes one of a name and a UUID.
func TestARemovalByUUID(t *testing.T) {
	req := dmRequest(dmDevRemove, "", "part1-x", 0, nil, 0)
	if name, uuid := cString(req[48:48+dmNameLen]), cString(req[176:176+dmUUIDLen]); name != "" || uuid != "part1-x" {
		t.Errorf("name %q, uuid %q", name, uuid)
	}
	if got := dmDevice(unix.Mkdev(253, 300)); got != "dm-300" {
		t.Errorf("%s", got)
	}
}
