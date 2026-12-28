// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/deploy/udev"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// Others on the host read the devices (reader_test.go), on krbd.

// read starts a process that reads the first block of f's device, as a helper of udev
// does, and returns once the read waits in the kernel. done has how the process ended.
func (f *krbdFixture) read(t *testing.T) (done chan error) {
	t.Helper()
	cmd := exec.Command("dd", "if="+f.dev, "of=/dev/null", "bs=4096", "count=1")
	cmd.Stderr = t.Output()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done = make(chan error, 1)
	eventually(t, "a read of the device waits", func() bool {
		stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", cmd.Process.Pid))
		_, state, _ := strings.Cut(string(stat), ") ")
		info, ierr := f.n.dm.Info(dmName(f.att()))
		return err == nil && ierr == nil && strings.HasPrefix(state, "D") && info.OpenCount == 1
	})
	go func() { done <- cmd.Wait() }()
	return done
}

// ended is how the reader of done ended.
func ended(t *testing.T, done chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the reader still waits")
		return nil
	}
}

// TestKrbdAReadOfTheSuspendedDevice: the read is answered, and the volume has what was
// written.
func TestKrbdAReadOfTheSuspendedDevice(t *testing.T) {
	requireKrbd(t)
	t.Run("while Unstage lets go", func(t *testing.T) {
		f := newKrbdFixture(t)
		clients := f.clients(t)
		writeDirect(t, f.dev, 0)
		_ = f.cached(t, pattern(7), 1<<20).Close()
		var done chan error
		t.Cleanup(faults.Set("krbdplugin.unstage.suspended", func() error { done = f.read(t); return nil }))
		f.says(t, flushed, true, clients, "of a device that somebody reads")
		if err := ended(t, done); err == nil {
			t.Error("the read of a device that is gone succeeded")
		}
		f.gone(t)
		if !bytes.Equal(readImage(t, f.vol, 1<<20), pattern(7)) {
			t.Error("the volume lacks what was written")
		}
	})
	t.Run("after the plugin died", func(t *testing.T) {
		f := newKrbdFixture(t)
		clients := f.clients(t)
		_ = f.cached(t, pattern(7), 1<<20).Close()
		reset := faults.Set("krbdplugin.unstage.suspended", func() error { return errCrash })
		f.unavailable(t, "that dies")
		reset()
		done := f.read(t)
		f.restart(t)
		f.says(t, unsure, true, clients, "after the crash")
		if err := ended(t, done); err != nil {
			t.Errorf("the read of a device that ran again: %v", err)
		}
		f.gone(t)
		if !bytes.Equal(readImage(t, f.vol, 1<<20), pattern(7)) {
			t.Error("the volume lacks what was written")
		}
	})
}

// TestKrbdAReaderOfTheMapping: somebody has the mapping below the device open. It is
// never suspended, so Ceph answers every read, and with the close the unmap goes on.
func TestKrbdAReaderOfTheMapping(t *testing.T) {
	requireKrbd(t)
	f := newKrbdFixture(t)
	clients := f.clients(t)
	r, err := os.Open(f.n.k.Device(oneMapping(t, f.n, f.att()).ID))
	if err != nil {
		t.Fatal(err)
	}
	f.unavailable(t, "while somebody has the mapping open")
	if _, err := r.ReadAt(make([]byte, 4096), 8<<20); err != nil {
		t.Errorf("reading the mapping: %v", err)
	}
	_ = r.Close()
	f.says(t, flushed, true, clients, "once it is closed")
	f.gone(t)
}

// uevent is what the kernel tells udev of a device.
type uevent struct{ action, cookie string }

// uevents listens from now on. The returned func has what came since of the device dev,
// a name in /sys/block.
func uevents(t *testing.T) (of func(dev string) []uevent) {
	t.Helper()
	const kernelEvents = 1
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, unix.NETLINK_KOBJECT_UEVENT)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	if err := errors.Join(unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUFFORCE, 16<<20), unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK, Groups: kernelEvents})); err != nil {
		t.Fatal(err)
	}
	came := map[string][]uevent{}
	return func(dev string) []uevent {
		buf := make([]byte, 64<<10)
		for {
			n, _, err := unix.Recvfrom(fd, buf, unix.MSG_DONTWAIT)
			if errors.Is(err, unix.EAGAIN) {
				return came[dev]
			}
			if err != nil {
				t.Fatal(err)
			}
			what, rest, _ := bytes.Cut(buf[:n], []byte{0})
			action, path, _ := strings.Cut(string(what), "@")
			e := uevent{action: action}
			for v := range bytes.SplitSeq(rest, []byte{0}) {
				if c, ok := strings.CutPrefix(string(v), "DM_COOKIE="); ok {
					e.cookie = c
				}
			}
			came[filepath.Base(path)] = append(came[filepath.Base(path)], e)
		}
	}
}

// TestKrbdUdevLeavesTheDeviceAlone: with every change of the device the kernel tells
// udev not to look at it, and udev does as it is told. The node stays as the plugin made
// it.
func TestKrbdUdevLeavesTheDeviceAlone(t *testing.T) {
	requireKrbd(t)
	events := uevents(t)
	f := newKrbdFixture(t)
	dev, err := filepath.EvalSymlinks(f.dev)
	if err != nil {
		t.Fatal(err)
	}
	info, err := f.n.dm.Info(dmName(f.att()))
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("dm-%d", unix.Minor(info.Dev))
	t.Logf("%s is %s", dev, name)

	if out, err := exec.Command("mkswap", f.dev).CombinedOutput(); err != nil {
		t.Fatalf("mkswap: %v: %s", err, out)
	}
	settleUdev(t)
	told := events(name)
	want := uevent{"change", strconv.Itoa(udevFlags << 16)}
	if !slices.Contains(told, want) {
		t.Fatalf("the kernel tells udev %+v of a staged device, want %+v", told, want)
	}

	seen := func(when string) {
		t.Helper()
		var st unix.Stat_t
		if err := unix.Stat(f.dev, &st); err != nil || st.Rdev != info.Dev || st.Mode&0o777 != 0o600 || st.Uid != 0 || st.Gid != 0 {
			t.Errorf("%s the node is %d:%d, %o, of %d:%d: %v", when, unix.Major(st.Rdev), unix.Minor(st.Rdev), st.Mode, st.Uid, st.Gid, err)
		}
		props := udevadm(t, "info", "--query=property", "--path=/sys/block/"+name)
		if !strings.Contains(props, "DM_UDEV_RULES_VSN=") {
			t.Skipf("the host has no udev rules of device-mapper: %s", props)
		}
		if !strings.Contains(props, "DM_UDEV_DISABLE_OTHER_RULES_FLAG=1") || strings.Contains(props, "ID_FS_") {
			t.Errorf("%s udev knows of the device:\n%s", when, props)
		}
	}
	seen("after a write")
	// As at the host's start, or from a tool: an event without a cookie.
	udevadm(t, "trigger", "--action=change", "/sys/block/"+name)
	settleUdev(t)
	seen("after an event of somebody else")
	if _, err := f.unstage(t); err != nil {
		t.Fatal(err)
	}
	f.gone(t)
}

// hostUdevDir is UdevDir where udev is (byUdev).
func hostUdevDir() string {
	const machine = "/run/host/proc/1/root"
	if _, err := os.Stat(machine); err == nil {
		return machine + UdevDir
	}
	return UdevDir
}

// noUdevRule takes the plugin's rule away, as a boot does. udev has just looked for new
// rules when it returns, and does not again for 3 s.
func noUdevRule(t *testing.T) {
	t.Helper()
	dir := UdevDir + "/rules.d"
	byUdev(t, "", "sh", "-c", "rm -f "+dir+"/"+udev.DisksFile+" && { rmdir "+dir+" 2>/dev/null || true; } && udevadm control --reload")
}

// ran runs a command with in as its input.
func ran(t *testing.T, in, name string, args ...string) {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Stdin = strings.NewReader(in)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s: %v: %s", cmd, err, out)
	}
}

// stageAgain stages f's volume under a new attachment of the epoch.
func (f *krbdFixture) stageAgain(t *testing.T, epoch int64) {
	t.Helper()
	f.req = stageReq(t, f.vol, newID("att"), epoch, active, false)
	resp, err := f.n.Stage(t.Context(), f.req)
	if err != nil {
		t.Fatal(err)
	}
	f.dev = device(t, resp)
}

// looked reports whether udev knows what is on the device dev, a name in /sys/block.
func looked(t *testing.T, dev string) bool {
	t.Helper()
	return strings.Contains(udevadm(t, "info", "--query=property", "--path=/sys/class/block/"+dev), "ID_FS_")
}

// TestKrbdTheHostKeepsOffTheGuestsDisks: a host with LVM does not start the volume group
// that a guest has on its disk: it would have the mapping open for good. Nothing but the
// plugin installs the rule for that, and it holds for the first disk already.
func TestKrbdTheHostKeepsOffTheGuestsDisks(t *testing.T) {
	requireKrbd(t)
	log := slog.New(slog.NewTextHandler(t.Output(), nil))
	lvm := func(args ...string) {
		t.Helper()
		ran(t, "", "lvm", append(args, "--config", `devices { filter=["a|^/dev/mapper/ectobase-|","r|.*|"] use_devicesfile=0 } activation { udev_sync=0 udev_rules=0 }`)...)
	}
	group, partition := newKrbdFixture(t), newKrbdFixture(t)
	vg := "guest" + strconv.FormatInt(time.Now().UnixNano(), 36)
	lvm("vgcreate", vg, group.dev)
	lvm("lvcreate", "-an", "-Zn", "-Wn", "-L", "4M", "-n", "root", vg)
	swap := filepath.Join(t.TempDir(), "swap")
	ran(t, "", "truncate", "-s", "4M", swap)
	ran(t, "", "mkswap", swap)
	ran(t, "label: gpt\nstart=2048\n", "sfdisk", "--no-reread", "--no-tell-kernel", partition.dev)
	ran(t, "", "dd", "if="+swap, "of="+partition.dev, "bs=1M", "seek=1", "count=1", "conv=fsync")
	for _, f := range []*krbdFixture{group, partition} {
		if _, err := f.unstage(t); err != nil {
			t.Fatal(err)
		}
	}
	for i, c := range []struct {
		start  string
		before func(*testing.T)
	}{
		{"the first start after a boot", noUdevRule},
		{"a restart of the plugin", func(*testing.T) {}},
	} {
		t.Run(c.start, func(t *testing.T) {
			c.before(t)
			InstallUdevRule(t.Context(), hostUdevDir(), log)
			for _, d := range []struct {
				*krbdFixture
				part string // the part of rbd<N> with the content
			}{{group, ""}, {partition, "p1"}} {
				d.stageAgain(t, int64(2+i))
				disk := fmt.Sprintf("rbd%d", oneMapping(t, d.n, d.att()).ID) + d.part
				settleUdev(t)
				if looked(t, disk) {
					t.Errorf("udev looked at what is on %s", disk)
				}
				holders, err := filepath.Glob("/sys/class/block/" + disk + "/holders/*/dm/name")
				if err != nil {
					t.Fatal(err)
				}
				for _, h := range holders {
					if by, err := os.ReadFile(h); err != nil || strings.TrimSpace(string(by)) != dmName(d.att()) {
						t.Errorf("%s has %s open: %v", by, disk, err)
					}
				}
				if _, err := d.unstage(t); err != nil {
					t.Fatal(err)
				}
				d.gone(t)
			}
		})
	}
}

// TestKrbdTheRuleComesToAMappedDisk: a plugin that is updated while VMs run brings the
// rule. It causes no event of their disks, and counts from their next one on.
func TestKrbdTheRuleComesToAMappedDisk(t *testing.T) {
	requireKrbd(t)
	f := newKrbdFixture(t)
	ran(t, "", "mkswap", f.dev)
	if _, err := f.unstage(t); err != nil {
		t.Fatal(err)
	}
	noUdevRule(t)
	f.stageAgain(t, 2)
	clients := f.clients(t)
	disk := fmt.Sprintf("rbd%d", oneMapping(t, f.n, f.att()).ID)
	info, err := f.n.dm.Info(dmName(f.att()))
	if err != nil {
		t.Fatal(err)
	}
	dm := fmt.Sprintf("dm-%d", unix.Minor(info.Dev))
	settleUdev(t)
	if !looked(t, disk) {
		t.Fatalf("without the rule udev does not know what is on %s: the test shows nothing", disk)
	}

	guest := f.cached(t, pattern(1), 1<<20)
	events := uevents(t)
	InstallUdevRule(t.Context(), hostUdevDir(), slog.New(slog.NewTextHandler(t.Output(), nil)))
	settleUdev(t)
	if of, below := events(dm), events(disk); len(of)+len(below) != 0 {
		t.Errorf("the rule caused the events %+v of the device and %+v of the mapping", of, below)
	}
	udevadm(t, "trigger", "--action=change", "/sys/block/"+disk)
	settleUdev(t)
	if looked(t, disk) {
		t.Errorf("after the next event udev still knows what is on %s", disk)
	}
	if _, err := guest.WriteAt(pattern(2), 2<<20); err != nil {
		t.Errorf("the guest's write: %v", err)
	}
	_ = guest.Close()
	f.says(t, flushed, true, clients, "of a disk that was mapped before the rule")
	f.gone(t)
	for i := range 2 {
		if !bytes.Equal(readImage(t, f.vol, int64(i+1)<<20), pattern(byte(i+1))) {
			t.Errorf("the volume lacks write %d", i+1)
		}
	}
}
