// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdnode

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
)

// fakeKernel is an rbd bus in memory, its devices files in a directory.
type fakeKernel struct {
	dir string

	mu   sync.Mutex
	next int
	maps map[int]fakeMap
	open map[int]bool
	// mapErr, when set, fails every Map.
	mapErr error
	// maps counts the Map calls.
	mapCalls int
}

type fakeMap struct {
	spec mapSpec
}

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
	if _, err := addString(s, "k", time.Second); err != nil {
		return 0, err
	}
	id := k.next
	k.next++
	k.maps[id] = fakeMap{spec: s}
	return id, os.WriteFile(k.Device(id), nil, 0o660)
}

func (k *fakeKernel) Unmap(id int) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.open[id] {
		return errBusy
	}
	delete(k.maps, id)
	_ = os.Remove(k.Device(id))
	return nil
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
		out = append(out, mapping{ID: id, Pool: m.spec.Conn.Pool, Namespace: m.spec.Conn.Namespace, Image: m.spec.Conn.Image, User: m.spec.User})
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

// errENXIO is what the kernel answers for an image with a feature it
// lacks.
var errENXIO error = &os.PathError{Op: "write", Path: "/sys/bus/rbd/add_single_major", Err: syscall.ENXIO}
