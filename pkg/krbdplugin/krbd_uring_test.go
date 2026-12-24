// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
)

// Requests that outlive the process that made them: a VMM's, killed while Ceph is
// out of reach. They still reach Ceph once it is back, so until then the host has
// not let go, whoever answers for the VMM.

// uringEnv makes the test binary such a process, on the device that it names.
const uringEnv = "ECTOBASE_KRBD_URING_DEVICE"

// uringWrites are the writes it makes, of pattern(i+1) at uringAt(i).
const uringWrites = 4

func uringAt(i int) int64 { return int64(i+1) << 20 }

// uringParams is the kernel's io_uring_params.
type uringParams struct {
	sqEntries, cqEntries, flags, sqThreadCPU, sqThreadIdle, features, wqFD uint32
	resv                                                                   [3]uint32
	sq, cq                                                                 [10]uint32
}

// uringSQE is its io_uring_sqe.
type uringSQE struct {
	opcode, flags        uint8
	ioprio               uint16
	fd                   int32
	off, addr            uint64
	len, rwFlags         uint32
	userData             uint64
	bufIndex, personalty uint16
	spliceFD             int32
	pad                  [2]uint64
}

// uringWriter opens dev past the page cache, says so, and on a line of its input
// submits its writes by io_uring and says so. It never looks for their completion.
func uringWriter(dev string) error {
	fd, err := unix.Open(dev, unix.O_RDWR|unix.O_DIRECT|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	var p uringParams
	ring, _, errno := unix.Syscall(unix.SYS_IO_URING_SETUP, uringWrites, uintptr(unsafe.Pointer(&p)), 0)
	if errno != 0 {
		return fmt.Errorf("io_uring_setup: %w", errno)
	}
	// p.sq is head, tail, mask, entries, flags, dropped, array.
	sq, err := unix.Mmap(int(ring), 0, int(p.sq[6]+4*p.sqEntries), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_POPULATE)
	if err != nil {
		return err
	}
	const sqesAt = 0x10000000 // IORING_OFF_SQES
	sqes, err := unix.Mmap(int(ring), sqesAt, int(p.sqEntries)*int(unsafe.Sizeof(uringSQE{})), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED|unix.MAP_POPULATE)
	if err != nil {
		return err
	}
	size := len(pattern(0))
	buf, err := unix.Mmap(-1, 0, uringWrites*size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANONYMOUS)
	if err != nil {
		return err
	}
	for i := range uringWrites {
		data := buf[i*size : (i+1)*size]
		copy(data, pattern(byte(i+1)))
		const opWrite = 23 // IORING_OP_WRITE
		*(*uringSQE)(unsafe.Pointer(&sqes[i*int(unsafe.Sizeof(uringSQE{}))])) = uringSQE{opcode: opWrite, fd: int32(fd), off: uint64(uringAt(i)),
			addr: uint64(uintptr(unsafe.Pointer(&data[0]))), len: uint32(size), userData: uint64(i)}
		*(*uint32)(unsafe.Pointer(&sq[int(p.sq[6])+4*i])) = uint32(i)
	}
	*(*uint32)(unsafe.Pointer(&sq[p.sq[1]])) = uringWrites // The kernel reads it at the call below.
	fmt.Println("open")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		return err
	}
	if n, _, errno := unix.Syscall6(unix.SYS_IO_URING_ENTER, ring, uringWrites, 0, 0, 0, 0); errno != 0 || n != uringWrites {
		return fmt.Errorf("io_uring_enter submitted %d: %w", n, errno)
	}
	fmt.Println("submitted")
	select {}
}

// linkDown takes this host's link to Ceph down, until up is called.
func linkDown(t *testing.T) (up func()) {
	t.Helper()
	addr := eritest.HostAddr(t, cephtest.Shared(t).MonHost)
	ifs, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range ifs {
		as, _ := i.Addrs()
		for _, a := range as {
			if n, ok := a.(*net.IPNet); ok && n.IP.String() == addr {
				set := func(to string) {
					if out, err := exec.Command("ip", "link", "set", "dev", i.Name, to).CombinedOutput(); err != nil {
						t.Errorf("ip link set %s %s: %v (%s)", i.Name, to, err, out)
					}
				}
				set("down")
				up = sync.OnceFunc(func() { set("up") })
				t.Cleanup(up)
				return up
			}
		}
	}
	t.Fatalf("no interface has %s", addr)
	return nil
}

// orphans has a process submit writes to f's device once cut has cut Ceph off, and
// kills it. The writes are outstanding when it returns: outstanding tells how many.
func orphans(t *testing.T, f *krbdFixture, cut func()) (outstanding func() int) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(self)
	cmd.Env = append(os.Environ(), uringEnv+"="+f.dev)
	cmd.Stderr = t.Output()
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewReader(out)
	says := func(want string) {
		t.Helper()
		if got, err := lines.ReadString('\n'); err != nil || got != want+"\n" {
			_ = cmd.Process.Kill()
			t.Fatalf("the writer says %q, %v; want %s", got, err, want)
		}
	}
	says("open")
	cut()
	if _, err := in.Write([]byte("\n")); err != nil {
		t.Fatal(err)
	}
	says("submitted")

	inflight := fmt.Sprintf("/sys/block/rbd%d/inflight", oneMapping(t, f.n, f.att()).ID)
	outstanding = func() int {
		b, err := os.ReadFile(inflight)
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		n, serr := 0, err
		if fields := bytes.Fields(b); err == nil && len(fields) == 2 {
			n, serr = strconv.Atoi(string(fields[1]))
		}
		if serr != nil {
			t.Fatalf("%s: %q, %v", inflight, b, serr)
		}
		return n
	}
	eventually(t, "the writes are under way", func() bool { return outstanding() == uringWrites })
	start := time.Now()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	died := make(chan struct{})
	go func() { _ = cmd.Wait(); close(died) }()
	select {
	case <-died:
		t.Logf("FACT the killed process is gone after %v, with %d writes outstanding", time.Since(start).Round(time.Millisecond), outstanding())
	case <-time.After(10 * time.Second):
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", cmd.Process.Pid))
		t.Logf("FACT the killed process stays, with %d writes outstanding: %s", outstanding(), b)
	}
	return outstanding
}

// written reports how many of the writes are in the volume.
func written(t *testing.T, vol string) (n int) {
	t.Helper()
	for i := range uringWrites {
		if bytes.Equal(readImage(t, vol, uringAt(i)), pattern(byte(i+1))) {
			n++
		}
	}
	return n
}

// TestKrbdRequestsOfADeadProcess: no word of the host, and no way to take the
// device away, before Ceph answered the last request of a killed process.
func TestKrbdRequestsOfADeadProcess(t *testing.T) {
	requireKrbd(t)
	// held shows that nothing is said or taken while requests are outstanding.
	held := func(t *testing.T, f *krbdFixture, outstanding func() int) {
		t.Helper()
		id := oneMapping(t, f.n, f.att()).ID
		for _, when := range []string{"with requests outstanding", "again", "after a restart of the plugin"} {
			_, err := f.unstage(t)
			t.Logf("FACT Unstage %s: %v", when, err)
			f.unavailable(t, when)
			f.restart(t)
		}
		if err := f.n.dm.Remove(dmName(f.att())); !errors.Is(err, errBusy) {
			t.Errorf("removing the dm device: %v, want busy", err)
		}
		if err := os.WriteFile("/sys/bus/rbd/remove_single_major", []byte(strconv.Itoa(id)), 0); !errors.Is(err, syscall.EBUSY) {
			t.Errorf("unmapping: %v, want busy", err)
		}
		if n := outstanding(); n != uringWrites {
			t.Fatalf("%d writes are outstanding, want %d: the test shows nothing", n, uringWrites)
		}
	}
	// answered waits for the first statement, which must find no request.
	answered := func(t *testing.T, f *krbdFixture, outstanding func() int) {
		t.Helper()
		start := time.Now()
		eventually(t, "Unstage answers", func() bool { _, err := f.unstage(t); return err == nil })
		if n := outstanding(); n != 0 {
			t.Fatalf("the host let go with %d requests outstanding", n)
		}
		t.Logf("FACT Unstage answered %v after Ceph did", time.Since(start).Round(time.Millisecond))
	}

	t.Run("the link comes back", func(t *testing.T) {
		f := newKrbdFixture(t)
		clients, up := f.clients(t), func() {}
		outstanding := orphans(t, f, func() { up = linkDown(t) })
		held(t, f, outstanding)
		up()
		answered(t, f, outstanding)
		if n := written(t, f.vol); n != uringWrites {
			t.Errorf("%d of %d writes are in the volume at the statement", n, uringWrites)
		}
		f.says(t, flushed, true, clients, "once the link is back")
		f.gone(t)
	})
	t.Run("the client is excluded", func(t *testing.T) {
		f := newKrbdFixture(t)
		clients, answer := f.clients(t), func() {}
		outstanding := orphans(t, f, func() { answer = pauseOSDs(t); knowsThePause(t, f) })
		_, addr := verifyDevice(t, f.dev, cephtest.Shared(t).Pool, f.vol, cephtest.Image)
		blocklistAddr(t, addr)
		held(t, f, outstanding)
		answer()
		answered(t, f, outstanding)
		if n := written(t, f.vol); n != 0 {
			t.Errorf("%d writes of an excluded client are in the volume", n)
		}
		f.says(t, unsure, true, clients, "of an excluded client")
		f.gone(t)
	})
	// What the plugin does where a dm device does not go, and what `force` does.
	for what, take := range map[string]func(f *krbdFixture, id int) error{
		"another table": func(f *krbdFixture, _ int) error {
			d := &dmState{Name: dmName(f.att()), UUID: dmUUID(f.att())}
			info, err := f.n.verifyDM(d)
			if err != nil {
				return err
			}
			return f.n.errorTable(d, info)
		},
		"a forced unmap": func(_ *krbdFixture, id int) error {
			return os.WriteFile("/sys/bus/rbd/remove_single_major", []byte(strconv.Itoa(id)+" force"), 0)
		},
	} {
		t.Run(what+" waits", func(t *testing.T) {
			f, answer := newKrbdFixture(t), func() {}
			id := oneMapping(t, f.n, f.att()).ID
			outstanding := orphans(t, f, func() { answer = pauseOSDs(t); knowsThePause(t, f) })
			taken := make(chan error, 1)
			go func() { taken <- take(f, id) }()
			select {
			case err := <-taken:
				t.Errorf("it took the device with %d writes outstanding: %v", outstanding(), err)
				taken <- err
			case <-time.After(5 * time.Second):
			}
			if signed, err := f.unstage(t); err == nil {
				t.Errorf("the host let go meanwhile: %v", signed)
			} else {
				t.Logf("FACT Unstage meanwhile: %v", err)
			}
			answer()
			if err := <-taken; err != nil {
				t.Fatal(err)
			}
			eventually(t, "Unstage answers", func() bool { _, err := f.unstage(t); return err == nil })
			if n := written(t, f.vol); n != uringWrites {
				t.Errorf("%d of %d writes are in the volume: the others were dropped", n, uringWrites)
			}
		})
	}
}
