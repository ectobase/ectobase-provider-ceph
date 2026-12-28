// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// fakeBusyGrace is the fake's busyGrace: Unmap waits this long for an open
// device to close.
const fakeBusyGrace = 50 * time.Millisecond

// fakeKernel is an rbd bus in memory, its devices files in a directory.
// Like the kernel's, a mapping's config_info is its add string, and
// Mappings reads its user and ro from it.
type fakeKernel struct {
	dir string

	mu   sync.Mutex
	next int
	boot int
	maps map[int]fakeMap
	open map[int]bool
	// mapErr, when set, fails every Map.
	mapErr error
	// mapThenFail, when set, fails every Map after the mapping is made
	// (the kernel mapped; its device did not appear in time, or the
	// context ended).
	mapThenFail error
	// unmapCrash, when set, fails Unmap with errCrash before anything is
	// unmapped, as if the agent had died just before.
	unmapCrash bool
	// mapCalls counts the Map calls.
	mapCalls int
	// held are the held keys, by description.
	held map[string]string
	// readOnlyCaps are the users whose caps are read-only: a read-write
	// Map of theirs fails EACCES.
	readOnlyCaps map[string]bool
	// dm is the fake device-mapper of the fake kernel's devices.
	dm *fakeDM
	// refused are the mappings whose Probe Ceph answers with an error, probeErr
	// and flushErr what Probe and Flush of a device's node fail with.
	refused            map[int]bool
	probeErr, flushErr error
	// A Map waits for mapHang, and never comes back if the host goes down.
	mapHang *heldMap
	// A Probe waits for probeHang.
	probeHang chan struct{}
	// A Flush waits for flushHang.
	flushHang chan struct{}
	// flushes counts the Flush calls, probes the Probe calls.
	flushes, probes, unmaps int
	// An Unmap waits for unmapHang, its mapping off the list: leaving has the user
	// of its client.
	unmapHang chan struct{}
	leaving   map[int]string
	// clientsErr fails ClientUsers; strangers are users of other clients.
	clientsErr error
	strangers  []string
	// exclusive makes a read-write Map of an image another read-write
	// mapping has fail EROFS, as krbd's exclusive mappings do. Off for
	// core's conformance suite: its node-tier rows stage two read-write
	// holders of a volume on one host (TestConformance's skip list).
	exclusive bool
}

// heldMap is a Map that the kernel has not answered: arrived is closed once there is
// one.
type heldMap struct {
	once            sync.Once
	arrived, answer chan struct{}
}

type fakeMap struct {
	spec   mapSpec
	config string
	// stated, when set, is what the client states whatever the options say.
	stated netip.Addr
}

// states is the address that m's client states: ip= of its options.
func (m fakeMap) states() netip.Addr {
	if m.stated.IsValid() {
		return m.stated
	}
	_, ip, _ := strings.Cut(m.config, ",ip=")
	ip, _, _ = strings.Cut(ip, ",")
	return netip.MustParseAddr(strings.Trim(ip, "[]"))
}

// String prints m by its spec's String: fmt would print the unexported
// spec field by field, its key with it.
func (m fakeMap) String() string { return m.spec.String() }

// GoString is String.
func (m fakeMap) GoString() string { return "krbdplugin.fakeMap{" + m.String() + "}" }

// String prints k without its mappings, whose specs fmt would print field
// by field from the unexported map.
func (k *fakeKernel) String() string { return "fakeKernel(" + k.dir + ")" }

// GoString is String.
func (k *fakeKernel) GoString() string { return k.String() }

// ClientUsers has a client for every mapping, and for every Unmap that waits.
func (k *fakeKernel) ClientUsers() ([]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	users := slices.Concat(k.strangers, slices.Collect(maps.Values(k.leaving)))
	for _, m := range k.maps {
		users = append(users, m.spec.User)
	}
	return users, k.clientsErr
}

func newFakeKernel(t testing.TB) *fakeKernel {
	k := &fakeKernel{leaving: map[int]string{}, dir: t.TempDir(), maps: map[int]fakeMap{}, open: map[int]bool{}, held: map[string]string{}, readOnlyCaps: map[string]bool{}, refused: map[int]bool{}}
	k.dm = newFakeDM(k)
	return k
}

func (k *fakeKernel) Device(id int) string { return filepath.Join(k.dir, "rbd"+strconv.Itoa(id)) }

func (k *fakeKernel) Map(_ context.Context, s mapSpec) (int, error) {
	k.mu.Lock()
	hang, boot := k.mapHang, k.boot
	k.mu.Unlock()
	if hang != nil {
		hang.once.Do(func() { close(hang.arrived) })
		<-hang.answer
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.mapCalls++
	if k.boot != boot {
		return 0, errors.New("the host went down")
	}
	if k.mapErr != nil {
		return 0, k.mapErr
	}
	keyName := "ectobase:" + s.User + ":1"
	if s.HeldKey != "" {
		if _, ok := k.held[s.HeldKey]; !ok {
			return 0, errNoHeldKey
		}
		keyName = s.HeldKey
	}
	if !s.ReadOnly {
		if k.readOnlyCaps[s.User] {
			return 0, &os.PathError{Op: "write", Path: "/sys/bus/rbd/add_single_major", Err: syscall.EACCES}
		}
		// An exclusive mapping of the image elsewhere: krbd's EROFS.
		for _, m := range k.maps {
			if k.exclusive && !m.spec.ReadOnly && m.spec.Conn.Handle() == s.Conn.Handle() {
				return 0, &os.PathError{Op: "write", Path: "/sys/bus/rbd/add_single_major", Err: syscall.EROFS}
			}
		}
	}
	config, err := addString(s, keyName, time.Second)
	if err != nil {
		return 0, err
	}
	id := k.next
	k.next++
	k.maps[id] = fakeMap{spec: s, config: config}
	if err := os.WriteFile(k.Device(id), nil, 0o644); err != nil {
		return 0, err
	}
	if err := os.Chmod(k.Device(id), 0o644); err != nil {
		return 0, err
	}
	if k.mapThenFail != nil {
		return 0, k.mapThenFail
	}
	return id, nil
}

// Unmap waits fakeBusyGrace for an open device to close, as the real one
// waits busyGrace.
func (k *fakeKernel) Unmap(id int, busy func()) error {
	k.mu.Lock()
	crash := k.unmapCrash
	k.unmaps++
	k.mu.Unlock()
	if crash {
		return errCrash
	}
	deadline := time.Now().Add(fakeBusyGrace)
	for {
		k.mu.Lock()
		if !k.open[id] && !k.dm.over(id) && !k.carries("rbd"+strconv.Itoa(id)) {
			m, hang := k.maps[id], k.unmapHang
			delete(k.maps, id)
			_ = os.Remove(k.Device(id))
			if hang != nil {
				k.leaving[id] = m.spec.User
				k.mu.Unlock()
				<-hang
				k.mu.Lock()
				delete(k.leaving, id)
			}
			k.mu.Unlock()
			return nil
		}
		k.mu.Unlock()
		busy()
		if time.Now().After(deadline) {
			return errBusy
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// sys is the fake's /sys: it has the devices that others on the host put on the disks.
func (k *fakeKernel) sys() string { return filepath.Join(k.dir, "sys") }

// addDisk adds a disk with partitions to sys.
func (k *fakeKernel) addDisk(t testing.TB, disk string, partitions ...string) {
	t.Helper()
	for _, dev := range append([]string{""}, partitions...) {
		dir, class := filepath.Join(k.sys(), "devices", disk, dev), filepath.Join(k.sys(), "class/block", filepath.Base(filepath.Join(disk, dev)))
		if err := errors.Join(os.MkdirAll(filepath.Join(dir, "holders"), 0o755), os.MkdirAll(filepath.Dir(class), 0o755)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(dir, class); err != nil && !errors.Is(err, os.ErrExist) {
			t.Fatal(err)
		}
		if dev != "" {
			if err := os.WriteFile(filepath.Join(dir, "partition"), []byte("1\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// putOn has the host put the device dev on others. With a name it is of device-mapper.
func (k *fakeKernel) putOn(t testing.TB, dev, name, uuid string, below ...string) {
	t.Helper()
	k.addDisk(t, dev)
	files := map[string]string{}
	if name != "" {
		files["dm/name"], files["dm/uuid"] = name, uuid
	}
	for _, b := range below {
		if _, err := os.Stat(filepath.Join(k.sys(), "class/block", b)); err != nil {
			k.addDisk(t, b)
		}
		files["slaves/"+b], files["../"+b+"/holders/"+dev] = "", ""
	}
	for f, text := range files {
		path := filepath.Join(k.sys(), "class/block", dev) + "/" + f
		if b, ok := strings.CutPrefix(f, "../"); ok {
			path = filepath.Join(k.sys(), "class/block", b)
		}
		if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o755), os.WriteFile(path, []byte(text+"\n"), 0o644)); err != nil {
			t.Fatal(err)
		}
	}
	if name != "" {
		k.dm.mu.Lock()
		defer k.dm.mu.Unlock()
		k.dm.devs[name] = &fakeDMDev{uuid: uuid, foreign: dev}
	}
}

// carries reports whether something is on dev.
func (k *fakeKernel) carries(dev string) bool {
	hs, _ := (&blockDevs{sys: k.sys()}).holders(dev)
	return len(hs) > 0
}

// forceUnmap removes the mapping id though its device is in use.
func (k *fakeKernel) forceUnmap(id int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.maps, id)
	_ = os.Remove(k.Device(id))
}

func (k *fakeKernel) Mappings() ([]mapping, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []mapping
	for id := 0; id < k.next; id++ {
		m, ok := k.maps[id]
		if !ok {
			continue
		}
		user, ro, excl := configInfo(m.config)
		out = append(out, mapping{ID: id, Pool: m.spec.Conn.Pool, Namespace: m.spec.Conn.Namespace, Image: m.spec.Conn.Image, User: user, ReadOnly: ro, Exclusive: excl,
			ClientAddr: netip.AddrPortFrom(m.states(), 0).String() + fmt.Sprintf("/%d", 1000+id), ClientID: fmt.Sprintf("client%d", 4000+id), Dev: fakeDev(id), Size: fakeSize})
	}
	return out, nil
}

func (k *fakeKernel) Probe(id int) error {
	k.mu.Lock()
	k.probes++
	hang := k.probeHang
	k.mu.Unlock()
	if hang != nil {
		<-hang
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.refused[id] {
		return errRefused
	}
	return k.probeErr
}

func (k *fakeKernel) Flush(dev string) error {
	k.mu.Lock()
	k.flushes++
	hang := k.flushHang
	k.mu.Unlock()
	if hang != nil { // as the real one, it has the device open meanwhile
		k.dm.setOpen(filepath.Base(dev), true)
		<-hang
		defer k.dm.setOpen(filepath.Base(dev), false)
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.flushErr
}

// reboot is a reboot of the host: every device and key is gone.
func (k *fakeKernel) reboot() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.boot++
	clear(k.maps)
	clear(k.held)
	k.dm.mu.Lock()
	defer k.dm.mu.Unlock()
	clear(k.dm.devs)
}

func (k *fakeKernel) bootID() (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.boot == 0 {
		return testBoot, nil
	}
	return fmt.Sprintf("boot-%d", k.boot), nil
}

// idOf returns the id of attachment att's read-write mapping.
func (k *fakeKernel) idOf(t testing.TB, att string) int {
	t.Helper()
	ms, _ := k.Mappings()
	for _, m := range ms {
		if m.ofAttachment(att) && !m.ReadOnly {
			return m.ID
		}
	}
	t.Fatalf("attachment %s has no read-write mapping", att)
	return 0
}

// spec returns mapping id's spec.
func (k *fakeKernel) spec(id int) (mapSpec, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	m, ok := k.maps[id]
	return m.spec, ok
}

func (k *fakeKernel) setOpen(id int, open bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.open[id] = open
}

func (k *fakeKernel) count() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.maps)
}

// errCrash is what a crash knob fails with.
var errCrash = errors.New("the agent crashed")

// errENXIO is what the kernel answers for an image with a feature it
// lacks.
var errENXIO error = &os.PathError{Op: "write", Path: "/sys/bus/rbd/add_single_major", Err: syscall.ENXIO}

// fakeDev is mapping id's device number.
func fakeDev(id int) uint64 { return unix.Mkdev(251, uint32(id)<<4) }

// fakeSize is every fake mapping's size: 16 MiB.
const fakeSize = 16 << 20

func (k *fakeKernel) HoldKey(desc, key string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.held[desc] = key
	return nil
}

func (k *fakeKernel) DropKey(desc string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.held, desc)
	return nil
}

func (k *fakeKernel) HeldKeys() ([]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Sorted(maps.Keys(k.held)), nil
}

// heldCount is the number of held keys.
func (k *fakeKernel) heldCount() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.held)
}

// fakeDM is device-mapper in memory, its nodes files in the fake kernel's
// directory. A linear table's params name a fake mapping by its Dev.
type fakeDM struct {
	k    *fakeKernel
	mu   sync.Mutex
	devs map[string]*fakeDMDev
	next uint32
	// calls records the calls, "<verb> <name>", in order.
	calls []string
	// failRemove is what a Remove fails with.
	failRemove error
}

type fakeDMDev struct {
	uuid           string
	dev            uint64
	live, inactive *dmTarget
	suspended      bool
	open           bool
	// foreign is the name in /sys of a device that is not the plugin's.
	foreign string
	// target is the type of its table, linear if it is empty.
	target string
	// readers are processes that read the device while it is suspended. Each has it
	// open until its read is answered.
	readers int
	// undrained: a request of the device stays without an answer.
	undrained bool
	// hang, if set, is what a suspend waits for.
	hang chan struct{}
}

// over reports whether a dm device has mapping id open.
func (m *fakeDM) over(id int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	params := linearOver(fakeDev(id), 0).Params
	for _, d := range m.devs {
		for _, t := range []*dmTarget{d.live, d.inactive} {
			if t != nil && t.Type == "linear" && t.Params == params {
				return true
			}
		}
	}
	return false
}

func newFakeDM(k *fakeKernel) *fakeDM { return &fakeDM{k: k, devs: map[string]*fakeDMDev{}} }

func (m *fakeDM) record(verb, name string) { m.calls = append(m.calls, verb+" "+name) }

func (m *fakeDM) Info(name string) (dmInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.devs[name]
	if d == nil {
		return dmInfo{}, nil
	}
	hs, _ := (&blockDevs{sys: m.k.sys()}).holders(dmDevice(d.dev))
	open := d.readers + len(hs)
	if d.open {
		open++
	}
	return dmInfo{Exists: true, Name: name, UUID: d.uuid, Dev: d.dev, Suspended: d.suspended, Active: d.live != nil, Inactive: d.inactive != nil, OpenCount: open}, nil
}

func (m *fakeDM) Create(name, uuid string) (dmInfo, error) {
	m.mu.Lock()
	if m.devs[name] != nil {
		m.mu.Unlock()
		return dmInfo{}, syscall.EBUSY
	}
	m.record("create", name)
	m.devs[name] = &fakeDMDev{uuid: uuid, dev: unix.Mkdev(253, m.next)}
	m.next++
	m.mu.Unlock()
	return m.Info(name)
}

func (m *fakeDM) dev(name string) (*fakeDMDev, error) {
	d := m.devs[name]
	if d == nil {
		return nil, syscall.ENXIO
	}
	return d, nil
}

func (m *fakeDM) Load(name string, t dmTarget) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, err := m.dev(name)
	if err != nil {
		return err
	}
	m.record("load "+t.Type, name)
	d.inactive = &t
	return nil
}

func (m *fakeDM) Clear(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, err := m.dev(name)
	if err != nil {
		return err
	}
	m.record("clear", name)
	d.inactive = nil
	return nil
}

func (m *fakeDM) Suspend(name string, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, err := m.dev(name)
	if err != nil {
		return err
	}
	m.record("suspend", name)
	if d.hang != nil {
		m.mu.Unlock()
		<-d.hang
		m.mu.Lock()
	}
	if d.undrained {
		return errUndrained
	}
	d.suspended = true
	return nil
}

func (m *fakeDM) Resume(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, err := m.dev(name)
	if err != nil {
		return err
	}
	m.record("resume", name)
	if d.inactive != nil {
		d.live, d.inactive = d.inactive, nil
	}
	if d.live == nil {
		return syscall.EINVAL
	}
	d.suspended, d.readers = false, 0
	return nil
}

func (m *fakeDM) Table(name string, inactive bool) (dmTarget, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, err := m.dev(name)
	if err != nil {
		return dmTarget{}, false, err
	}
	t := d.live
	if inactive {
		t = d.inactive
	}
	if t == nil {
		return dmTarget{}, false, nil
	}
	return *t, true, nil
}

func (m *fakeDM) Types(name string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d := m.devs[name]; d == nil {
		return nil, nil
	} else if d.target != "" {
		return []string{"linear", d.target}, nil
	}
	return []string{"linear"}, nil
}

func (m *fakeDM) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.devs[name]
	if d == nil {
		return nil
	}
	m.record("remove", name)
	if m.failRemove != nil {
		return m.failRemove
	}
	dev := d.foreign
	if dev == "" {
		dev = dmDevice(d.dev)
	}
	if d.open || d.readers > 0 || m.k.carries(dev) {
		return errBusy
	}
	delete(m.devs, name)
	if d.foreign != "" {
		below, _ := filepath.Glob(filepath.Join(m.k.sys(), "devices/*/holders", dev))
		parts, _ := filepath.Glob(filepath.Join(m.k.sys(), "devices/*/*/holders", dev))
		for _, h := range slices.Concat(below, parts, []string{filepath.Join(m.k.sys(), "class/block", dev), filepath.Join(m.k.sys(), "devices", dev)}) {
			if err := os.RemoveAll(h); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *fakeDM) RemoveUUID(uuid string) error {
	m.mu.Lock()
	name := ""
	for n, d := range m.devs {
		if d.uuid == uuid {
			name = n
		}
	}
	m.mu.Unlock()
	return m.Remove(name)
}

func (m *fakeDM) Path(name string) string { return filepath.Join(m.k.dir, "mapper", name) }

func (m *fakeDM) MakeNode(name string, _ uint64) error {
	if err := os.MkdirAll(filepath.Dir(m.Path(name)), 0o755); err != nil {
		return err
	}
	return os.WriteFile(m.Path(name), nil, 0o600)
}

func (m *fakeDM) RemoveNode(name string, _ uint64) error {
	if err := os.Remove(m.Path(name)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// setOpen marks dm device name open (a hypervisor holds it) or closed.
func (m *fakeDM) setOpen(name string, open bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d := m.devs[name]; d != nil {
		d.open = open
	}
}

// read has a process read dm device name. Unless that is suspended, the read is
// answered before read returns.
func (m *fakeDM) read(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d := m.devs[name]; d != nil && d.suspended {
		d.readers++
	}
}

// did reports whether the call verb was made for dm device name.
func (m *fakeDM) did(verb, name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Contains(m.calls, verb+" "+name)
}

// setUndrained leaves a request of dm device name without an answer.
func (m *fakeDM) setUndrained(name string, undrained bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d := m.devs[name]; d != nil {
		d.undrained = undrained
	}
}

// live returns dm device name's live table, and whether it exists.
func (m *fakeDM) state(name string) (fakeDMDev, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.devs[name]
	if d == nil {
		return fakeDMDev{}, false
	}
	return *d, true
}
