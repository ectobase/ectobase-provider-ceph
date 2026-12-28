// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// The host puts devices of its own on a guest's disk (holders.go), on krbd. Each of these
// tests first shows that the disk is stuck if the plugin does not see them.

// blind has f's plugin not see what is on the devices, until the returned func runs.
func (f *krbdFixture) blind() (see func()) {
	n, sys := f.n, f.n.blocks.sys
	n.blocks.sys = "/nowhere"
	return func() { n.blocks.sys = sys }
}

// stuckBlind checks that Unstage does not get anywhere while the plugin is blind.
func (f *krbdFixture) stuckBlind(t *testing.T) {
	t.Helper()
	see := f.blind()
	defer see()
	f.unavailable(t, "that does not see what is on the disk: the test shows nothing")
}

// unavailableFor is unavailable, with an error that has why.
func (f *krbdFixture) unavailableFor(t *testing.T, why string) {
	t.Helper()
	_, err := f.unstage(t)
	if err == nil || !strings.Contains(err.Error(), why) {
		t.Fatalf("Unstage: %v, want one that says %q", err, why)
	}
	t.Logf("Unstage: %v", err)
}

// partitioned is a staged disk with a partition from 1 MiB on.
func partitioned(t *testing.T) *krbdFixture {
	t.Helper()
	f := newKrbdFixture(t)
	ran(t, "label: gpt\nstart=2048\n", "sfdisk", "--no-reread", "--no-tell-kernel", f.dev)
	return f
}

// putMap maps f's partition as Talos and kpartx do: part1-<UUID of the device>. It is
// false if there is one, or no device.
func (f *krbdFixture) putMap(dm devMapper) bool {
	name := dmName(f.att()) + "-part1"
	info, err := dm.Info(dmName(f.att()))
	if err != nil || !info.Exists {
		return false
	}
	if m, err := dm.Create(name, "part1-"+dmUUID(f.att())); err != nil {
		return false
	} else if err := dm.Load(name, dmTarget{Length: 8 << 20 / 512, Type: "linear", Params: fmt.Sprintf("%d:%d 2048", unix.Major(info.Dev), unix.Minor(info.Dev))}); err != nil {
		_ = dm.Remove(name)
		return false
	} else if err := dm.Resume(name); err != nil {
		return false
	} else {
		return dm.MakeNode(name, m.Dev) == nil
	}
}

// mapsAgain does as Talos does, but all the time: it looks at the device every few
// milliseconds, and maps its partition if it can read the disk.
func (f *krbdFixture) mapsAgain(t *testing.T, every time.Duration) (made func() int, stop func()) {
	t.Helper()
	dm, dev := f.n.dm, f.dev
	var mu sync.Mutex
	n, end := 0, make(chan struct{})
	var over sync.WaitGroup
	over.Go(func() {
		for {
			select {
			case <-end:
				return
			case <-time.After(every):
			}
			disk, err := os.Open(dev)
			if err != nil {
				continue
			}
			_, err = disk.ReadAt(make([]byte, 4096), 0)
			_ = disk.Close()
			if err == nil && f.putMap(dm) {
				mu.Lock()
				n++
				mu.Unlock()
			}
		}
	})
	stop = sync.OnceFunc(func() { close(end); over.Wait() })
	t.Cleanup(stop)
	return func() int { mu.Lock(); defer mu.Unlock(); return n }, stop
}

// TestKrbdPartitionMapsThatComeBack: the host maps the partitions of the disk again as
// soon as they are gone. Unstage gets through, and what was written through a map is on
// the volume.
func TestKrbdPartitionMapsThatComeBack(t *testing.T) {
	requireKrbd(t)
	for _, every := range []time.Duration{5 * time.Millisecond, 40 * time.Millisecond} {
		t.Run(every.String(), func(t *testing.T) {
			f := partitioned(t)
			made, stop := f.mapsAgain(t, every)
			for epoch := int64(2); epoch < 12; epoch++ {
				eventually(t, "the host has mapped the partition", func() bool { return made() > 0 })
				if epoch == 2 {
					f.stuckBlind(t)
				}
				clients := f.clients(t)
				m, err := os.OpenFile(f.dev+"-part1", os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := m.WriteAt(pattern(byte(epoch)), 1<<20); err != nil {
					t.Fatal(err)
				}
				_ = m.Close()
				start := time.Now()
				st := f.says(t, flushed, true, clients, "of a disk that the host maps")
				t.Logf("Unstage took %v, the host made %d maps", time.Since(start).Round(time.Millisecond), made())
				if !st.GetNoClientLeft() {
					t.Error("the statement does not say that no client is left")
				}
				stop()
				f.gone(t)
				if !bytes.Equal(readImage(t, f.vol, 2<<20), pattern(byte(epoch))) {
					t.Fatal("the volume lacks what was written through the map")
				}
				f.stageAgain(t, epoch)
				made, stop = f.mapsAgain(t, every)
			}
			stop()
			if _, err := f.unstage(t); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestKrbdTheVMsDiskKeepsItsMaps: while the hypervisor has the device open, Unstage
// changes nothing.
func TestKrbdTheVMsDiskKeepsItsMaps(t *testing.T) {
	requireKrbd(t)
	f := partitioned(t)
	clients := f.clients(t)
	if !f.putMap(f.n.dm) {
		t.Fatal("no map")
	}
	guest := f.cached(t, pattern(1), 4<<20)
	f.unavailable(t, "while the VM runs")
	if info, err := f.n.dm.Info(dmName(f.att()) + "-part1"); err != nil || !info.Exists {
		t.Errorf("the map is gone while the VM runs: %+v, %v", info, err)
	}
	if _, err := guest.WriteAt(pattern(2), 5<<20); err != nil {
		t.Error(err)
	}
	_ = guest.Close()
	f.says(t, flushed, true, clients, "after the VM")
	f.gone(t)
	if !bytes.Equal(readImage(t, f.vol, 5<<20), pattern(2)) {
		t.Error("the volume lacks what the guest wrote")
	}
}

// lvmOn runs lvm, which sees only the device sees.
func lvmOn(t *testing.T, sees string, args ...string) {
	t.Helper()
	ran(t, "", "lvm", append(args, "--config", fmt.Sprintf(`devices { filter=["a|^%s$|","r|.*|"] use_devicesfile=0 } activation { udev_sync=0 udev_rules=0 monitoring=0 }`, sees))...)
}

// place is where the host starts a guest's volume group.
type place struct {
	// partition: it is in the partition, not on the disk.
	partition bool
	// mapping: it is started on /dev/rbd<N>, not on the plugin's device.
	mapping bool
}

func (p place) String() string {
	return fmt.Sprintf("in a partition %v, on the mapping %v", p.partition, p.mapping)
}

// withGroup is a disk, not staged, of a guest that has a volume group there.
func withGroup(t *testing.T, partition bool) (f *krbdFixture, vg string) {
	t.Helper()
	vg = "guest" + strconv.FormatInt(time.Now().UnixNano(), 36)
	f = newKrbdFixture(t)
	pv := f.dev
	if partition {
		ran(t, "label: gpt\nstart=2048\n", "sfdisk", "--no-reread", "--no-tell-kernel", f.dev)
		if pv += "-part1"; !f.putMap(f.n.dm) {
			t.Fatal("no map")
		}
	}
	lvmOn(t, pv, "vgcreate", vg, pv)
	lvmOn(t, pv, "lvcreate", "-an", "-Zn", "-Wn", "-L", "4M", "-n", "root", vg)
	if _, err := f.unstage(t); err != nil {
		t.Fatal(err)
	}
	return f, vg
}

// start starts the volume group vg of f's staged disk at p, as the host does.
func (f *krbdFixture) start(t *testing.T, vg string, p place) {
	t.Helper()
	pv := f.dev
	if p.mapping {
		pv = f.n.k.Device(oneMapping(t, f.n, f.att()).ID)
	}
	switch {
	case p.partition && p.mapping:
		pv += "p1"
		eventually(t, "the kernel has the partition", func() bool { _, err := os.Stat(pv); return err == nil })
	case p.partition:
		if pv += "-part1"; !f.putMap(f.n.dm) {
			t.Fatal("no map")
		}
	}
	lvmOn(t, pv, "vgchange", "-ay", vg)
}

// lost has the plugin die in an Unstage once the device is gone, with the mapping still
// there.
func (f *krbdFixture) lost(t *testing.T) {
	t.Helper()
	defer faults.Set("krbdplugin.unstage.removed", func() error { return errCrash })()
	f.unavailable(t, "that dies")
	f.restart(t)
}

// root is a node of the volume root of the group, for the test.
func root(t *testing.T, f *krbdFixture, vg string) string {
	t.Helper()
	info, err := f.n.dm.Info(vg + "-root")
	if err != nil || !info.Exists {
		t.Fatalf("the volume group is not started: %+v, %v", info, err)
	}
	if err := f.n.dm.MakeNode(vg+"-root", info.Dev); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(f.n.dm.Path(vg + "-root")) })
	return f.n.dm.Path(vg + "-root")
}

// eachPlace runs test with a volume group that the host started at each kind of place. The
// kernel lets nobody use a partition of the mapping while the plugin's device is on it, so
// that one is started when the device is gone.
func eachPlace(t *testing.T, test func(t *testing.T, f *krbdFixture, vg string, clients []string)) {
	for _, p := range []place{{false, false}, {true, false}, {false, true}, {true, true}} {
		t.Run(p.String(), func(t *testing.T) {
			f, vg := withGroup(t, p.partition)
			f.stageAgain(t, 2)
			clients := f.clients(t)
			if p.partition && p.mapping {
				f.lost(t)
			}
			f.start(t, vg, p)
			test(t, f, vg, clients)
		})
	}
}

// TestKrbdAGuestsVolumeGroup: the host started it. It goes with the VM, and what is on
// it stays.
func TestKrbdAGuestsVolumeGroup(t *testing.T) {
	requireKrbd(t)
	eachPlace(t, func(t *testing.T, f *krbdFixture, vg string, clients []string) {
		d, err := os.OpenFile(root(t, f, vg), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		mark := []byte("written on the host " + vg)
		if _, err := d.WriteAt(mark, 0); err != nil {
			t.Fatal(err)
		}
		_ = d.Close()
		f.stuckBlind(t)
		f.says(t, flushed, true, clients, "of a disk with a volume group that the host started")
		f.gone(t)
		if info, err := f.n.dm.Info(vg + "-root"); err != nil || info.Exists {
			t.Errorf("the volume group is still there: %+v, %v", info, err)
		}
		found := false
		for off := int64(1 << 20); off < 16<<20; off += 1 << 20 {
			found = found || bytes.HasPrefix(readImage(t, f.vol, off), mark)
		}
		if !found {
			t.Error("the volume lacks what was written to the volume group")
		}
	})
}

// TestKrbdAMountedVolumeOfAGuest: the host uses it. So it stays, the error names it, and
// Unstage goes on once it is unmounted.
func TestKrbdAMountedVolumeOfAGuest(t *testing.T) {
	requireKrbd(t)
	eachPlace(t, func(t *testing.T, f *krbdFixture, vg string, clients []string) {
		dev, at := root(t, f, vg), filepath.Join(t.TempDir(), "mnt")
		ran(t, "", "mkfs.ext4", "-q", dev)
		ran(t, "", "mkdir", at)
		ran(t, "", "mount", dev, at)
		unmount := sync.OnceFunc(func() { ran(t, "", "umount", at) })
		defer unmount()
		for range 2 {
			f.unavailableFor(t, fmt.Sprintf("%q, which is open, mounted at %s", vg+"-root", at))
			f.restart(t)
		}
		ran(t, "", "touch", filepath.Join(at, "file"))
		unmount()
		f.says(t, flushed, true, clients, "once it is unmounted")
		f.gone(t)
	})
}

// TestKrbdTheHostsVolumeOnAGuestsDisk: a volume that is also on a disk of the host is
// not the plugin's to remove.
func TestKrbdTheHostsVolumeOnAGuestsDisk(t *testing.T) {
	requireKrbd(t)
	for _, mapping := range []bool{false, true} {
		t.Run(fmt.Sprintf("on the mapping %v", mapping), func(t *testing.T) {
			f := newKrbdFixture(t)
			clients := f.clients(t)
			file := filepath.Join(t.TempDir(), "disk")
			ran(t, "", "truncate", "-s", "8M", file)
			loop := strings.TrimSpace(output(t, "losetup", "-f", "--show", file))
			defer ran(t, "", "losetup", "-d", loop)
			dev, name := f.dev, "both"+f.att()
			if mapping {
				dev = f.n.k.Device(oneMapping(t, f.n, f.att()).ID)
			}
			ran(t, fmt.Sprintf("0 8192 linear %s 8192\n8192 8192 linear %s 0\n", dev, loop), "dmsetup", "create", name, "--noudevsync", "--noudevrules")
			remove := sync.OnceFunc(func() { ran(t, "", "dmsetup", "remove", name, "--noudevsync", "--noudevrules") })
			defer remove()
			for range 2 {
				f.unavailableFor(t, fmt.Sprintf("%q, which is also on %s", name, filepath.Base(loop)))
				f.restart(t)
			}
			if info, err := f.n.dm.Info(name); err != nil || !info.Exists {
				t.Fatalf("the host's volume is gone: %+v, %v", info, err)
			}
			remove()
			f.says(t, flushed, true, clients, "once the host removed it")
			f.gone(t)
		})
	}
}

// TestKrbdThePluginDiesWithTheHostsDevices on the disk, at each step. The next one goes
// on.
func TestKrbdThePluginDiesWithTheHostsDevices(t *testing.T) {
	requireKrbd(t)
	for _, step := range []string{"started", "suspended", "removed"} {
		t.Run(step, func(t *testing.T) {
			f, vg := withGroup(t, false)
			f.stageAgain(t, 2)
			f.start(t, vg, place{mapping: true})
			clients := f.clients(t)
			reset := faults.Set("krbdplugin.unstage."+step, func() error {
				if step == "suspended" {
					f.putMap(f.n.dm) // On the suspended device.
				}
				return errCrash
			})
			f.unavailable(t, "that dies")
			reset()
			if step == "started" && !f.putMap(f.n.dm) {
				t.Fatal("no map")
			}
			root(t, f, vg)
			f.restart(t)
			f.stuckBlind(t)
			f.restart(t)
			outcome := unsure
			if step == "removed" {
				outcome = flushed
			}
			f.says(t, outcome, true, clients, "after the crash")
			f.gone(t)
		})
	}
}

// quickHost starts a volume group as soon as there is a mapping.
type quickHost struct {
	kernel
	start func(dev string)
}

func (k quickHost) Map(ctx context.Context, spec mapSpec) (int, error) {
	id, err := k.kernel.Map(ctx, spec)
	if err == nil {
		k.start(k.Device(id))
	}
	return id, err
}

// TestKrbdAVolumeGroupBeforeTheDevice: the host starts what is in the partition before the
// plugin has its device on the mapping, and Stage fails. The Unstage after it lets go.
func TestKrbdAVolumeGroupBeforeTheDevice(t *testing.T) {
	requireKrbd(t)
	f, vg := withGroup(t, true)
	k := f.n.k
	f.n.k = quickHost{k, func(dev string) {
		eventually(t, "the kernel has the partition", func() bool { _, err := os.Stat(dev + "p1"); return err == nil })
		lvmOn(t, dev+"p1", "vgchange", "-ay", vg)
	}}
	f.req = stageReq(t, f.vol, newID("att"), 2, active, false)
	if resp, err := f.n.Stage(t.Context(), f.req); err == nil {
		t.Fatalf("Stage beside a volume group: %v", resp)
	} else {
		t.Logf("Stage: %v", err)
	}
	f.n.k = k
	clients := f.clients(t)
	f.stuckBlind(t)
	f.says(t, flushed, true, clients, "after a Stage that failed")
	f.gone(t)
}

// output is what a command says.
func output(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		t.Fatalf("%s %q: %v", name, args, err)
	}
	return string(out)
}

// onHost runs dmsetup, without udev.
func onHost(t *testing.T, table string, args ...string) {
	t.Helper()
	ran(t, table, "dmsetup", append(args, "--noudevsync", "--noudevrules")...)
}

// writesTo is how many writes the kernel has made to the disk rbd<id>, whoever asked.
func writesTo(t *testing.T, id int) string {
	t.Helper()
	stat, err := os.ReadFile(fmt.Sprintf("/sys/block/rbd%d/stat", id))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Fields(string(stat))[4]
}

// startCache has the host start a new cache on f's disk, its metadata from 1 MiB on. stop
// removes it.
func (f *krbdFixture) startCache(t *testing.T) (cache string, stop func()) {
	t.Helper()
	empty := f.cached(t, make([]byte, 64<<10), 1<<20) // For the kernel to make new metadata.
	if err := empty.Sync(); err != nil {
		t.Fatal(err)
	}
	_ = empty.Close()
	var parts, numbers []string
	for i, part := range []string{"meta", "fast", "slow"} {
		name := part + f.att()
		onHost(t, fmt.Sprintf("0 8192 linear %s %d\n", f.dev, 2048+i*8192), "create", name)
		info, err := f.n.dm.Info(name)
		if err != nil || !info.Exists {
			t.Fatal(info, err)
		}
		parts = append(parts, name)
		numbers = append(numbers, fmt.Sprintf("%d:%d", unix.Major(info.Dev), unix.Minor(info.Dev)))
	}
	cache = "cache" + f.att()
	onHost(t, fmt.Sprintf("0 8192 cache %s 64 1 writeback smq 0\n", strings.Join(numbers, " ")), "create", cache)
	return cache, func() {
		for _, name := range append([]string{cache}, parts...) {
			if info, err := f.n.dm.Info(name); err == nil && info.Exists {
				onHost(t, "", "remove", name)
			}
		}
	}
}

// TestKrbdADeviceThatWritesWhenItGoes: the kernel writes what it has in memory of a cache
// when that is removed. The host started the guest's before the guest did, and knows
// nothing of what the guest wrote since. So Unstage leaves it, and writes nothing.
//
// The host's cache may write at any time, for others: a "dmsetup status" is enough. So a
// write during an Unstage says nothing yet, but one of Unstage's own comes every time.
// Unstage does not wait here, so that it is over in milliseconds.
func TestKrbdADeviceThatWritesWhenItGoes(t *testing.T) {
	requireKrbd(t)
	f := newKrbdFixture(t)
	clients := f.clients(t)
	disk := oneMapping(t, f.n, f.att()).ID
	const tries = 10
	for try := 1; ; try++ {
		cache, stop := f.startCache(t)
		defer stop()
		// A cache looks once a second whether it has to write. The pause grows, to get out of
		// step with one who asks at intervals.
		time.Sleep(2*time.Second + time.Duration(try)*130*time.Millisecond)
		guest := f.cached(t, pattern(byte(try)), 1<<20) // Over the cache's metadata.
		if err := guest.Sync(); err != nil {
			t.Fatal(err)
		}
		_ = guest.Close()
		intact := func() bool { return bytes.Equal(readImage(t, f.vol, 1<<20), pattern(byte(try))) }

		grace := f.n.opts.busyGrace
		f.n.opts.busyGrace = 0
		// The counts are around the reads, so that they miss no write in between.
		before := writesTo(t, disk)
		clean := intact()
		f.unavailableFor(t, fmt.Sprintf("%q, which is of type cache", cache))
		f.n.opts.busyGrace = grace
		still := intact()
		after := writesTo(t, disk)
		if !clean || after != before {
			if try == tries {
				t.Fatalf("there was a write around each of %d Unstages", tries)
			}
			t.Logf("intact before the Unstage: %v; %s writes before it, %s after: again", clean, before, after)
			stop()
			continue
		}
		if !still {
			t.Fatal("what the guest wrote is gone, without a write")
		}
		stop()
		if intact() {
			t.Fatal("the removal of a cache writes nothing here: the test shows nothing")
		}
		break
	}
	f.says(t, flushed, true, clients, "once the host removed it")
	f.gone(t)
}
