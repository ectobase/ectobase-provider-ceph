//go:build simtest

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// disks are the images that the hosts mapped, and what Ceph acknowledged to their VMs.
type disks struct {
	admin *rados.Conn

	mu   sync.Mutex
	all  map[string]*disk
	errs []error
	// looks counts the blocks that were compared.
	looks int
}

// disk is one image. acknowledged is the newest mark that a VM was told is written, by slot.
type disk struct {
	name, pool, namespace, objects string

	mu           sync.Mutex
	holders      uint64
	acknowledged [slots]mark
	bad          bool
}

func (ds *disks) of(c rbdconn.Connection) *disk {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	d := ds.all[c.Handle()]
	if d == nil {
		d = &disk{name: c.Handle(), pool: c.Pool, namespace: c.Namespace}
		ds.all[d.name] = d
	}
	return d
}

func (d *disk) nextHolder() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.holders++
	return d.holders
}

func (d *disk) wrote(slot int, m mark) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.acknowledged[slot].before(m) {
		d.acknowledged[slot] = m
	}
}

func (d *disk) known() [slots]mark {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.acknowledged
}

// startedBy says whether holder wrote all that it writes once.
func (d *disk) startedBy(holder uint64) bool {
	known := d.known()
	return !slices.ContainsFunc(known[:firstSlots], func(m mark) bool { return m.Holder < holder })
}

// check reads d with the right of the cluster's operator and compares it with what the VMs
// were told: no block of an older holder lies over one of a newer one, and none that was
// acknowledged is missing.
func (ds *disks) check(d *disk) error {
	known := d.known() // before the disk: a write in between makes it only newer
	d.mu.Lock()
	objects := d.objects
	d.mu.Unlock()
	if objects == "" || known == [slots]mark{} {
		return nil
	}
	ioctx, err := ds.admin.OpenIOContext(d.pool)
	if err != nil {
		return err
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(d.namespace)
	b := make([]byte, slots*slotSize)
	if _, err := ioctx.Read(objects+".0000000000000000", b, 0); errors.Is(err, rados.ErrNotFound) {
		return nil // the disk was deleted
	} else if err != nil {
		return fmt.Errorf("reading %s: %w", d.name, err)
	}
	var errs []error
	for i, want := range known {
		got, err := markOf(b[i*slotSize : (i+1)*slotSize])
		switch {
		case err != nil:
		case got.Holder < want.Holder:
			err = fmt.Errorf("%w: %v lies over %v", errOlderHolder, got, want)
		case got.before(want):
			err = fmt.Errorf("a lost write: Ceph acknowledged %v, and there is %v", want, got)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s, block %d: %w", d.name, i, err))
		}
	}
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.looks += slots
	return errors.Join(errs...)
}

var errOlderHolder = errors.New("two writers")

// watch checks every disk again and again until ctx ends, and at each Unmap (note).
func (ds *disks) watch(ctx context.Context) {
	for ctx.Err() == nil {
		ds.checkAll()
		time.Sleep(250 * time.Millisecond)
	}
}

func (ds *disks) checkAll() {
	ds.mu.Lock()
	all := slices.Collect(maps.Values(ds.all))
	ds.mu.Unlock()
	for _, d := range all {
		ds.note(d)
	}
}

// note checks d, and keeps the first thing that is wrong with it.
func (ds *disks) note(d *disk) {
	err := ds.check(d)
	if err == nil {
		return
	}
	d.mu.Lock()
	known := d.bad
	d.bad = true
	d.mu.Unlock()
	if !known {
		ds.mu.Lock()
		defer ds.mu.Unlock()
		ds.errs = append(ds.errs, err)
	}
}

// wrong is what was found since the last call.
func (ds *disks) wrong() error {
	ds.checkAll()
	ds.mu.Lock()
	defer ds.mu.Unlock()
	err := errors.Join(ds.errs...)
	ds.errs = nil
	return err
}

// clientKernel is the kernel of one boot of a host whose mappings are processes with a
// connection to a real Ceph cluster (simClient). The list of them, their devices and
// device-mapper are fakeKernel's and fakeDM's: nothing of them is on this machine.
type clientKernel struct {
	*fakeKernel
	t     testing.TB
	disks *disks
	// env has the processes come from the host's address.
	env func(rbdconn.Connection) []string

	mu      sync.Mutex
	down    bool
	clients map[int]*simClient
	refused int64
}

func newClientKernel(t testing.TB, ds *disks, env func(rbdconn.Connection) []string) *clientKernel {
	return &clientKernel{fakeKernel: newFakeKernel(t), t: t, disks: ds, env: env, clients: map[int]*simClient{}}
}

func (k *clientKernel) client(id int) *simClient {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.clients[id]
}

func (k *clientKernel) Map(ctx context.Context, s mapSpec) (int, error) {
	conn := s.Conn
	if s.HeldKey != "" {
		k.fakeKernel.mu.Lock()
		conn.Key = k.held[s.HeldKey]
		k.fakeKernel.mu.Unlock()
		if conn.Key == "" {
			return 0, errNoHeldKey
		}
	}
	conn.User = s.User
	c, err := startClient(k.disks.of(conn), conn, s.ReadOnly, k.env(conn))
	if err != nil {
		return 0, err
	}
	c.disk.mu.Lock()
	c.disk.objects = c.Objects
	c.disk.mu.Unlock()
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.down {
		c.kill()
		return 0, errClientGone
	}
	id, err := k.fakeKernel.Map(ctx, s)
	if err != nil {
		c.kill()
		return 0, err
	}
	k.clients[id] = c
	return id, nil
}

func (k *clientKernel) Unmap(id int, busy func()) error {
	c := k.client(id)
	if c == nil {
		return nil
	}
	if k.dm.over(id) {
		return errBusy
	}
	if err := c.ask(doClose, 20*time.Second); err != nil {
		return err
	}
	c.kill()
	k.disks.note(c.disk)
	k.mu.Lock()
	k.refused += c.refused.Load()
	delete(k.clients, id)
	k.mu.Unlock()
	return k.fakeKernel.Unmap(id, busy)
}

func (k *clientKernel) Mappings() ([]mapping, error) {
	ms, err := k.fakeKernel.Mappings()
	for i := range ms {
		if c := k.client(ms[i].ID); c != nil {
			ms[i].ClientAddr, ms[i].ClientID, ms[i].Size = c.Addr, fmt.Sprintf("client%d", c.ID), c.Size
		}
	}
	return ms, err
}

// Probe waits as long as Ceph does not answer.
func (k *clientKernel) Probe(id int) error {
	c := k.client(id)
	if c == nil {
		return syscall.ENXIO
	}
	if err := c.ask(doProbe, 0); errors.Is(err, syscall.ESHUTDOWN) {
		return errRefused
	} else {
		return err
	}
}

// Flush has nothing to do: a VM's write is acknowledged once Ceph has it.
func (k *clientKernel) Flush(string) error { return nil }

// powerOff ends every client.
func (k *clientKernel) powerOff() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.down = true
	for _, c := range k.clients {
		c.kill()
		k.refused += c.refused.Load()
	}
	clear(k.clients)
}

// refusals counts the writes that Ceph refused to the clients of this boot.
func (k *clientKernel) refusals() int64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	n := k.refused
	for _, c := range k.clients {
		n += c.refused.Load()
	}
	return n
}

// writerDM is fakeDM, and a VM writes to each of its devices that lets writes through.
type writerDM struct {
	*fakeDM
	k *clientKernel
}

// writer is the client under device name's live table, if it may write.
func (m writerDM) writer(name string) *simClient {
	t, ok, err := m.Table(name, false)
	if err != nil || !ok || t.Type != "linear" {
		return nil
	}
	ms, _ := m.k.fakeKernel.Mappings()
	for _, x := range ms {
		if !x.ReadOnly && t.Params == linearOver(x.Dev, 0).Params {
			return m.k.client(x.ID)
		}
	}
	return nil
}

func (m writerDM) Resume(name string) error {
	if err := m.fakeDM.Resume(name); err != nil {
		return err
	}
	c := m.writer(name)
	if c == nil {
		return nil
	}
	m.k.mu.Lock()
	if c.holder == 0 {
		c.holder = c.disk.nextHolder()
	}
	m.k.mu.Unlock()
	return c.ask(doStart, 20*time.Second)
}

func (m writerDM) Suspend(name string, timeout time.Duration) error {
	if c := m.writer(name); c != nil {
		if err := c.ask(doStop, timeout); err != nil {
			return errUndrained
		}
	}
	return m.fakeDM.Suspend(name, timeout)
}

// hostEnv has a client connect from the host with address (10.0.x.y): to a monitor from
// the address that its credential states, as krbd's ip= does, and to an OSD from 127.1.x.y,
// which the daemons take for the host's (internal/cephtest/testdata/hostaddr.c).
func hostEnv(shim string, c *cephtest.Cluster, address string) func(rbdconn.Connection) []string {
	port := strings.Trim(c.MonHost[strings.LastIndex(c.MonHost, ":")+1:], "]/0 ")
	return func(conn rbdconn.Connection) []string {
		return []string{"LD_PRELOAD=" + shim, "LD_LIBRARY_PATH=" + os.Getenv("LD_LIBRARY_PATH"), "ECTOBASE_TEST_MON_PORT=" + port,
			"ECTOBASE_TEST_CLIENT_ADDR=" + conn.Address.String(), "ECTOBASE_TEST_BIND_ADDR=127.1" + strings.TrimPrefix(address, "10.0")}
	}
}
