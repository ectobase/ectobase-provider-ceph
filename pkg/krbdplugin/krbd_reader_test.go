// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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

// changes has, for each change of dm device dev that the kernel tells udev of until
// the returned func is called, its DM_COOKIE.
func changes(t *testing.T, of func() string) (stop func() []string) {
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
	return func() (cookies []string) {
		buf := make([]byte, 64<<10)
		for {
			n, _, err := unix.Recvfrom(fd, buf, unix.MSG_DONTWAIT)
			if errors.Is(err, unix.EAGAIN) {
				return cookies
			}
			if err != nil {
				t.Fatal(err)
			}
			what, rest, _ := bytes.Cut(buf[:n], []byte{0})
			if !strings.HasPrefix(string(what), "change@") || filepath.Base(string(what)) != of() {
				continue
			}
			cookie := ""
			for v := range bytes.SplitSeq(rest, []byte{0}) {
				if c, ok := strings.CutPrefix(string(v), "DM_COOKIE="); ok {
					cookie = c
				}
			}
			cookies = append(cookies, cookie)
		}
	}
}

// TestKrbdUdevLeavesTheDeviceAlone: with every change of the device the kernel tells
// udev not to look at it, and udev does as it is told. The node stays as the plugin made
// it.
func TestKrbdUdevLeavesTheDeviceAlone(t *testing.T) {
	requireKrbd(t)
	name := ""
	stop := changes(t, func() string { return name })
	f := newKrbdFixture(t)
	dev, err := filepath.EvalSymlinks(f.dev)
	if err != nil {
		t.Fatal(err)
	}
	info, err := f.n.dm.Info(dmName(f.att()))
	if err != nil {
		t.Fatal(err)
	}
	name = fmt.Sprintf("dm-%d", unix.Minor(info.Dev))
	t.Logf("%s is %s", dev, name)

	if out, err := exec.Command("mkswap", f.dev).CombinedOutput(); err != nil {
		t.Fatalf("mkswap: %v: %s", err, out)
	}
	settleUdev(t)
	cookies := stop()
	want := strconv.Itoa(udevFlags << 16)
	if len(cookies) == 0 || cookies[0] != want {
		t.Fatalf("the changes of a staged device have the cookies %q, want %s", cookies, want)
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

// TestKrbdTheHostKeepsOffTheGuestsDisks: with the rule of deploy/udev a host with LVM does
// not start the volume group that a guest has on its disk. It would have the mapping
// open for good.
func TestKrbdTheHostKeepsOffTheGuestsDisks(t *testing.T) {
	requireKrbd(t)
	rule := "/run/udev/rules.d/" + udev.DisksFile
	byUdev(t, udev.Disks, "sh", "-c", "mkdir -p /run/udev/rules.d && cat > "+rule+" && udevadm control --reload")
	t.Cleanup(func() { byUdev(t, "", "sh", "-c", "rm "+rule+" && udevadm control --reload") })
	run := func(in, name string, args ...string) {
		t.Helper()
		cmd := exec.Command(name, args...)
		cmd.Stdin = strings.NewReader(in)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v: %s", cmd, err, out)
		}
	}
	lvm := func(args ...string) {
		t.Helper()
		run("", "lvm", append(args, "--config", `devices { filter=["a|^/dev/mapper/ectobase-|","r|.*|"] use_devicesfile=0 } activation { udev_sync=0 udev_rules=0 }`)...)
	}
	vg := "guest" + strconv.FormatInt(time.Now().UnixNano(), 36)
	for what, c := range map[string]struct {
		guest func(dev string)
		disk  string // the device of rbd<N> that has the content
	}{
		"a volume group": {func(dev string) {
			lvm("vgcreate", vg, dev)
			lvm("lvcreate", "-an", "-Zn", "-Wn", "-L", "4M", "-n", "root", vg)
		}, ""},
		"a partition": {func(dev string) {
			run("label: gpt\nstart=2048\n", "sfdisk", "--no-reread", "--no-tell-kernel", dev)
			swap := filepath.Join(t.TempDir(), "swap")
			run("", "truncate", "-s", "4M", swap)
			run("", "mkswap", swap)
			run("", "dd", "if="+swap, "of="+dev, "bs=1M", "seek=1", "count=1", "conv=fsync")
		}, "p1"},
	} {
		t.Run(what, func(t *testing.T) {
			f := newKrbdFixture(t)
			c.guest(f.dev)
			if _, err := f.unstage(t); err != nil {
				t.Fatal(err)
			}
			// The host sees the disk for the first time with its content.
			f.req = stageReq(t, f.vol, newID("att"), 2, active, false)
			resp, err := f.n.Stage(t.Context(), f.req)
			if err != nil {
				t.Fatal(err)
			}
			f.dev = device(t, resp)
			disk := fmt.Sprintf("rbd%d", oneMapping(t, f.n, f.att()).ID) + c.disk
			settleUdev(t)
			if props := udevadm(t, "info", "--query=property", "--path=/sys/class/block/"+disk); strings.Contains(props, "ID_FS_") {
				t.Errorf("udev looked at what is on %s:\n%s", disk, props)
			}
			holders, err := filepath.Glob("/sys/class/block/" + disk + "/holders/*/dm/name")
			if err != nil {
				t.Fatal(err)
			}
			for _, h := range holders {
				if by, err := os.ReadFile(h); err != nil || strings.TrimSpace(string(by)) != dmName(f.att()) {
					t.Errorf("%s has %s open: %v", by, disk, err)
				}
			}
			if _, err := f.unstage(t); err != nil {
				t.Fatal(err)
			}
			f.gone(t)
		})
	}
}
