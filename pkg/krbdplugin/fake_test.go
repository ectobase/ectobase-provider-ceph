// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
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
	maps map[int]fakeMap
	open map[int]bool
	// mapErr, when set, fails every Map.
	mapErr error
	// mapThenFail, when set, fails every Map after the mapping is made
	// (the kernel mapped; its device did not appear in time, or the
	// context ended).
	mapThenFail error
	// unmapCrash, when set, panics with errCrash in Unmap before anything
	// is unmapped: the agent died just before.
	unmapCrash bool
	// mapCalls counts the Map calls.
	mapCalls int
}

type fakeMap struct {
	spec   mapSpec
	config string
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

func newFakeKernel(t testing.TB) *fakeKernel {
	return &fakeKernel{dir: t.TempDir(), maps: map[int]fakeMap{}, open: map[int]bool{}}
}

func (k *fakeKernel) Device(id int) string { return filepath.Join(k.dir, "rbd"+strconv.Itoa(id)) }

func (k *fakeKernel) Map(_ context.Context, s mapSpec) (int, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.mapCalls++
	if k.mapErr != nil {
		return 0, k.mapErr
	}
	config, err := addString(s, "ectobase:"+s.User+":1", time.Second)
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
func (k *fakeKernel) Unmap(id int) error {
	k.mu.Lock()
	crash := k.unmapCrash
	k.mu.Unlock()
	if crash {
		panic(errCrash)
	}
	deadline := time.Now().Add(fakeBusyGrace)
	for {
		k.mu.Lock()
		if !k.open[id] {
			delete(k.maps, id)
			_ = os.Remove(k.Device(id))
			k.mu.Unlock()
			return nil
		}
		k.mu.Unlock()
		if time.Now().After(deadline) {
			return errBusy
		}
		time.Sleep(5 * time.Millisecond)
	}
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
		user, ro := configInfo(m.config)
		out = append(out, mapping{ID: id, Pool: m.spec.Conn.Pool, Namespace: m.spec.Conn.Namespace, Image: m.spec.Conn.Image, User: user, ReadOnly: ro})
	}
	return out, nil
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

// errCrash is what a crash knob panics with.
var errCrash = errors.New("the agent crashed")

// errENXIO is what the kernel answers for an image with a feature it
// lacks.
var errENXIO error = &os.PathError{Op: "write", Path: "/sys/bus/rbd/add_single_major", Err: syscall.ENXIO}
