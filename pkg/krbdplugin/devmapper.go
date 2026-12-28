// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// The device-mapper devices of dm.go. The plugin talks to device-mapper through its
// ioctls (linux/dm-ioctl.h), with no dmsetup, and does not wait for udev: it makes the
// /dev/mapper/<name> node itself, as libdevmapper does without udev rules.

// dmTarget is a one-target table: sectors [0, Length) of Type, with
// Params ("<major>:<minor> 0" for a linear target over a device).
type dmTarget struct {
	Length uint64
	Type   string
	Params string
}

// linearOver is a linear table of length sectors over device dev.
func linearOver(dev uint64, length uint64) dmTarget {
	return dmTarget{Length: length, Type: "linear", Params: fmt.Sprintf("%d:%d 0", unix.Major(dev), unix.Minor(dev))}
}

// errorTable is an error table of length sectors: every I/O fails.
func errorTable(length uint64) dmTarget { return dmTarget{Length: length, Type: "error"} }

func (t dmTarget) String() string {
	return strings.TrimSpace(fmt.Sprintf("0 %d %s %s", t.Length, t.Type, t.Params))
}

// dmInfo is a device-mapper device as DM_DEV_STATUS reports it.
type dmInfo struct {
	Exists    bool
	Name      string
	UUID      string
	Dev       uint64
	Suspended bool
	// Active and Inactive: a live table, a loaded one not yet resumed.
	Active, Inactive bool
	ReadOnly         bool
	OpenCount        int
}

// devMapper is device-mapper; tests replace it.
type devMapper interface {
	// Info reports device name; Exists is false when there is none.
	Info(name string) (dmInfo, error)
	// Create makes device name with uuid and no table.
	Create(name, uuid string) (dmInfo, error)
	// Load loads t as name's inactive table, read-write.
	Load(name string, t dmTarget) error
	// Clear drops name's inactive table.
	Clear(name string) error
	// Suspend suspends name: I/O queues until Resume. It waits until every
	// request under way is answered; if that takes longer than timeout, it is
	// errUndrained and the device runs on.
	Suspend(name string, timeout time.Duration) error
	// Resume makes the inactive table, if any, the live one, and
	// resumes I/O.
	Resume(name string) error
	// Table returns name's live (or inactive) table; ok is false when
	// there is none.
	Table(name string, inactive bool) (t dmTarget, ok bool, err error)
	// Types are the target types of name's live table; none if there is no device.
	Types(name string) ([]string, error)
	// Remove removes name, suspended or not: errBusy while it is open.
	Remove(name string) error
	// RemoveUUID is Remove of the device with that UUID.
	RemoveUUID(uuid string) error
	// Path is name's node, /dev/mapper/<name>.
	Path(name string) string
	// MakeNode makes name's node for device dev, unless one of dev is
	// there.
	MakeNode(name string, dev uint64) error
	// RemoveNode removes name's node, if it is one of dev.
	RemoveNode(name string, dev uint64) error
}

// The dm ioctl interface (linux/dm-ioctl.h).
const (
	dmHeaderSize   = 312 // sizeof(struct dm_ioctl)
	dmSpecSize     = 40  // sizeof(struct dm_target_spec)
	dmNameLen      = 128
	dmUUIDLen      = 129
	dmMaxTypeName  = 16
	dmBufferSize   = 16 << 10
	dmVersionMajor = 4

	dmDevCreate   = 3
	dmDevRemove   = 4
	dmDevSuspend  = 6
	dmDevStatus   = 7
	dmTableLoad   = 9
	dmTableClear  = 10
	dmTableStatus = 12

	dmReadonlyFlag         = 1 << 0
	dmSuspendFlag          = 1 << 1
	dmStatusTableFlag      = 1 << 4
	dmActivePresentFlag    = 1 << 5
	dmInactivePresentFlag  = 1 << 6
	dmBufferFullFlag       = 1 << 8
	dmQueryInactiveTableFl = 1 << 12
)

// udevFlags tells udev's rules on the host to leave a device alone, as LVM does for
// its own hidden devices (libdevmapper.h, DM_UDEV_*). What is on it is the guest's: the
// host has no business to look for a file system, a volume group or a cache there. A
// helper that does so has the device open, and udev watches the device for the next one.
//
// The kernel passes the flags on in the device's event, in the upper half of
// DM_COOKIE. The lower half names a semaphore of a caller that waits for udev; 0 is
// nobody. The rules of device-mapper read the flags, and those of others go by them. The
// name below /dev/mapper, the owner and the mode are not affected.
const udevFlags = 1<<1 | // DM_UDEV_DISABLE_SUBSYSTEM_RULES_FLAG
	1<<2 | // DM_UDEV_DISABLE_DISK_RULES_FLAG: no blkid, no links below /dev/disk, no watch
	1<<3 | // DM_UDEV_DISABLE_OTHER_RULES_FLAG
	1<<6 // DM_UDEV_PRIMARY_SOURCE_FLAG: udev keeps the flags for later events of others

// dmIoctlNum is _IOWR(0xfd, nr, struct dm_ioctl).
func dmIoctlNum(nr uintptr) uintptr {
	return 3<<30 | dmHeaderSize<<16 | 0xfd<<8 | nr
}

// ioctlMapper is device-mapper through /dev/mapper/control.
type ioctlMapper struct {
	// dev is /dev.
	dev string
	// mknod makes a device node: unix.Mknod; tests replace it.
	mknod func(path string, mode uint32, dev uint64) error
}

func (m *ioctlMapper) Path(name string) string { return filepath.Join(m.dev, "mapper", name) }

// dmReply is what an ioctl answered.
type dmReply struct {
	flags     uint32
	targets   uint32
	openCount int32
	dev       uint64
	name      string
	uuid      string
	data      []byte
}

// dmRequest is the struct dm_ioctl of ioctl nr on device name, with flags, and with
// payload (target specs, count of them) after it.
func dmRequest(nr uintptr, name, uuid string, flags uint32, payload []byte, targets uint32) []byte {
	buf := make([]byte, dmHeaderSize+max(len(payload), dmBufferSize))
	le := binary.LittleEndian
	le.PutUint32(buf[0:], dmVersionMajor)
	le.PutUint32(buf[12:], uint32(len(buf)))
	le.PutUint32(buf[16:], dmHeaderSize)
	le.PutUint32(buf[20:], targets)
	le.PutUint32(buf[28:], flags)
	if nr == dmDevSuspend && flags&dmSuspendFlag == 0 {
		// A resume: the event after which udev looks at the device.
		le.PutUint32(buf[32:], udevFlags<<16) // event_nr
	}
	copy(buf[48:48+dmNameLen], name)
	copy(buf[176:176+dmUUIDLen], uuid)
	copy(buf[dmHeaderSize:], payload)
	return buf
}

// call runs dm ioctl nr (dmRequest), and returns the kernel's answer.
func (m *ioctlMapper) call(nr uintptr, name, uuid string, flags uint32, payload []byte, targets uint32) (dmReply, error) {
	if len(name) >= dmNameLen || len(uuid) >= dmUUIDLen {
		return dmReply{}, fmt.Errorf("device-mapper name %q or uuid %q too long", name, uuid)
	}
	f, err := os.OpenFile(filepath.Join(m.dev, "mapper", "control"), os.O_RDWR, 0)
	if err != nil {
		return dmReply{}, fmt.Errorf("opening device-mapper's control (is dm_mod loaded?): %w", err)
	}
	defer func() { _ = f.Close() }()
	buf, le := dmRequest(nr, name, uuid, flags, payload, targets), binary.LittleEndian
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), dmIoctlNum(nr), uintptr(unsafe.Pointer(&buf[0]))); errno != 0 {
		return dmReply{}, errno
	}
	r := dmReply{
		targets:   le.Uint32(buf[20:]),
		openCount: int32(le.Uint32(buf[24:])),
		flags:     le.Uint32(buf[28:]),
		dev:       le.Uint64(buf[40:]),
		name:      cString(buf[48 : 48+dmNameLen]),
		uuid:      cString(buf[176 : 176+dmUUIDLen]),
	}
	if r.flags&dmBufferFullFlag != 0 {
		return dmReply{}, errors.New("device-mapper: the answer does not fit the buffer")
	}
	start, size := le.Uint32(buf[16:]), le.Uint32(buf[12:])
	if start <= size && int(size) <= len(buf) {
		r.data = buf[start:size]
	}
	return r, nil
}

func cString(b []byte) string {
	if i := bytes.IndexByte(b, 0); i >= 0 {
		b = b[:i]
	}
	return string(b)
}

func (r dmReply) info() dmInfo {
	return dmInfo{
		Exists: true, Name: r.name, UUID: r.uuid, Dev: r.dev,
		Suspended: r.flags&dmSuspendFlag != 0,
		Active:    r.flags&dmActivePresentFlag != 0,
		Inactive:  r.flags&dmInactivePresentFlag != 0,
		ReadOnly:  r.flags&dmReadonlyFlag != 0,
		OpenCount: int(r.openCount),
	}
}

func (m *ioctlMapper) Info(name string) (dmInfo, error) {
	r, err := m.call(dmDevStatus, name, "", 0, nil, 0)
	// No device; or no device-mapper at all (no control node): none.
	if errors.Is(err, syscall.ENXIO) || errors.Is(err, os.ErrNotExist) {
		return dmInfo{}, nil
	}
	if err != nil {
		return dmInfo{}, fmt.Errorf("device-mapper status of %s: %w", name, err)
	}
	return r.info(), nil
}

func (m *ioctlMapper) Create(name, uuid string) (dmInfo, error) {
	r, err := m.call(dmDevCreate, name, uuid, 0, nil, 0)
	if err != nil {
		return dmInfo{}, fmt.Errorf("creating device-mapper device %s: %w", name, err)
	}
	return r.info(), nil
}

func (m *ioctlMapper) Load(name string, t dmTarget) error {
	if len(t.Type) >= dmMaxTypeName {
		return fmt.Errorf("target type %q too long", t.Type)
	}
	spec := make([]byte, dmSpecSize+len(t.Params)+1)
	spec = append(spec, make([]byte, (8-len(spec)%8)%8)...)
	le := binary.LittleEndian
	le.PutUint64(spec[0:], 0)
	le.PutUint64(spec[8:], t.Length)
	le.PutUint32(spec[20:], uint32(len(spec)))
	copy(spec[24:24+dmMaxTypeName], t.Type)
	copy(spec[dmSpecSize:], t.Params)
	if _, err := m.call(dmTableLoad, name, "", 0, spec, 1); err != nil {
		return fmt.Errorf("loading table %q into %s: %w", t, name, err)
	}
	return nil
}

func (m *ioctlMapper) Clear(name string) error {
	if _, err := m.call(dmTableClear, name, "", 0, nil, 0); err != nil {
		return fmt.Errorf("clearing %s's inactive table: %w", name, err)
	}
	return nil
}

func (m *ioctlMapper) Suspend(name string, timeout time.Duration) error {
	// The kernel waits for the requests as long as no signal comes, and takes the
	// suspend back if one does.
	err := interruptible(timeout, func() error {
		_, err := m.call(dmDevSuspend, name, "", dmSuspendFlag, nil, 0)
		return err
	})
	if errors.Is(err, syscall.EINTR) {
		return fmt.Errorf("suspending %s: %w within %v", name, errUndrained, timeout)
	}
	if err != nil {
		return fmt.Errorf("suspending %s: %w", name, err)
	}
	return nil
}

// endCall is a signal that nothing else uses. The Go runtime ignores it, as nobody
// asks for it (signal.Notify).
const endCall = syscall.Signal(60)

// interruptible runs call, a system call that waits, and ends it with a signal
// after timeout: then call's error is EINTR.
func interruptible(timeout time.Duration, call func() error) error {
	// The runtime has a handler for every signal, and each lets the kernel restart
	// the system call that it interrupts (SA_RESTART).
	if err := noRestart(endCall); err != nil {
		return err
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	thread := unix.Gettid()
	over := make(chan struct{})
	var signals sync.WaitGroup
	defer func() {
		close(over)
		signals.Wait()
		unix.Gettid() // Takes a last signal here, and not in another's call.
	}()
	signals.Go(func() {
		select {
		case <-over:
			return
		case <-time.After(timeout):
		}
		// Again, should it come before the call waits.
		for tick := time.NewTicker(100 * time.Millisecond); ; {
			_ = unix.Tgkill(os.Getpid(), thread, endCall)
			select {
			case <-over:
				tick.Stop()
				return
			case <-tick.C:
			}
		}
	})
	return call()
}

// noRestart has the handler of sig end the system calls it interrupts.
func noRestart(sig syscall.Signal) error {
	// struct sigaction of rt_sigaction(2), on amd64 and arm64.
	var act struct {
		handler  uintptr
		flags    uint64
		restorer uintptr
		mask     uint64
	}
	const restart = 0x10000000 // SA_RESTART
	size := unsafe.Sizeof(act.mask)
	if _, _, errno := unix.RawSyscall6(unix.SYS_RT_SIGACTION, uintptr(sig), 0, uintptr(unsafe.Pointer(&act)), size, 0, 0); errno != 0 {
		return fmt.Errorf("reading the handler of signal %d: %w", sig, errno)
	}
	if act.handler <= 1 { // SIG_DFL would end the process, SIG_IGN no call.
		return fmt.Errorf("signal %d has no handler", sig)
	}
	if act.flags&restart == 0 {
		return nil
	}
	act.flags &^= restart
	if _, _, errno := unix.RawSyscall6(unix.SYS_RT_SIGACTION, uintptr(sig), uintptr(unsafe.Pointer(&act)), 0, size, 0, 0); errno != 0 {
		return fmt.Errorf("changing the handler of signal %d: %w", sig, errno)
	}
	return nil
}

func (m *ioctlMapper) Resume(name string) error {
	if _, err := m.call(dmDevSuspend, name, "", 0, nil, 0); err != nil {
		return fmt.Errorf("resuming %s: %w", name, err)
	}
	return nil
}

func (m *ioctlMapper) Table(name string, inactive bool) (dmTarget, bool, error) {
	flags := uint32(dmStatusTableFlag)
	if inactive {
		flags |= dmQueryInactiveTableFl
	}
	r, err := m.call(dmTableStatus, name, "", flags, nil, 0)
	if err != nil {
		return dmTarget{}, false, fmt.Errorf("reading %s's table: %w", name, err)
	}
	present := r.flags&dmActivePresentFlag != 0
	if inactive {
		present = r.flags&dmInactivePresentFlag != 0
	}
	if !present || len(r.data) < dmSpecSize {
		return dmTarget{}, false, nil
	}
	le := binary.LittleEndian
	if r.targets != 1 {
		// Never one of the plugin's tables.
		return dmTarget{}, true, fmt.Errorf("%s's table has %d targets", name, r.targets)
	}
	if le.Uint64(r.data[0:]) != 0 {
		return dmTarget{}, true, fmt.Errorf("%s's table does not start at sector 0", name)
	}
	return dmTarget{
		Length: le.Uint64(r.data[8:]),
		Type:   cString(r.data[24 : 24+dmMaxTypeName]),
		Params: strings.TrimSpace(cString(r.data[dmSpecSize:])),
	}, true, nil
}

func (m *ioctlMapper) Types(name string) ([]string, error) {
	// The table, never the status: for that a cache writes its metadata.
	r, err := m.call(dmTableStatus, name, "", dmStatusTableFlag, nil, 0)
	if errors.Is(err, syscall.ENXIO) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading %s's table: %w", name, err)
	}
	types, err := targetTypes(r.data, r.targets)
	if err != nil {
		return nil, fmt.Errorf("%s's table: %w", name, err)
	}
	return types, nil
}

// targetTypes are the types of the n targets in data, an answer's struct dm_target_specs:
// each says where the next one starts, counted from the first.
func targetTypes(data []byte, n uint32) (types []string, err error) {
	for at := uint64(0); n > 0; n-- {
		if at+dmSpecSize > uint64(len(data)) {
			return nil, errors.New("the answer is too short")
		}
		spec := data[at:]
		types = append(types, cString(spec[24:24+dmMaxTypeName]))
		at = uint64(binary.LittleEndian.Uint32(spec[20:]))
	}
	return types, nil
}

func (m *ioctlMapper) Remove(name string) error { return m.remove(name, "") }

func (m *ioctlMapper) RemoveUUID(uuid string) error { return m.remove("", uuid) }

// remove takes a name or a UUID. It returns once the device let go of those below it.
func (m *ioctlMapper) remove(name, uuid string) error {
	_, err := m.call(dmDevRemove, name, uuid, 0, nil, 0)
	if errors.Is(err, syscall.ENXIO) {
		return nil
	}
	if errors.Is(err, syscall.EBUSY) {
		return errBusy
	}
	if err != nil {
		return fmt.Errorf("removing %s%s: %w", name, uuid, err)
	}
	return nil
}

// MakeNode makes /dev/mapper/<name> for dev, mode 0600, unless a node
// (or a udev symlink) of dev is there; a node of another device is
// replaced.
func (m *ioctlMapper) MakeNode(name string, dev uint64) error {
	path := m.Path(name)
	if got, err := nodeDev(path); err == nil && got == dev {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := m.mknod(path, unix.S_IFBLK|0o600, dev); err != nil && !errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("making %s: %w", path, err)
	}
	if got, err := nodeDev(path); err != nil || got != dev {
		return fmt.Errorf("%s is not the device %d:%d after its mknod (%v)", path, unix.Major(dev), unix.Minor(dev), err)
	}
	return nil
}

func (m *ioctlMapper) RemoveNode(name string, dev uint64) error {
	path := m.Path(name)
	got, err := nodeDev(path)
	if errors.Is(err, os.ErrNotExist) || (err == nil && got != dev) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// nodeDev returns the device number of the block device at path,
// following a symlink.
func nodeDev(path string) (uint64, error) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return 0, os.ErrNotExist
		}
		return 0, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFBLK {
		return 0, fmt.Errorf("%s is not a block device", path)
	}
	return st.Rdev, nil
}

// devOf parses a "major:minor" device number, as sysfs and a linear
// table write it.
func devOf(s string) (uint64, error) {
	maj, min, ok := strings.Cut(strings.TrimSpace(s), ":")
	if !ok {
		return 0, fmt.Errorf("%q is no major:minor", s)
	}
	a, err := strconv.ParseUint(maj, 10, 32)
	if err != nil {
		return 0, err
	}
	b, err := strconv.ParseUint(min, 10, 32)
	if err != nil {
		return 0, err
	}
	return unix.Mkdev(uint32(a), uint32(b)), nil
}
