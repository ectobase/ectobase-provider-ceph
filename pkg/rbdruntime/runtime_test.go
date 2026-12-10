// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// TestImportsCloseRacesStart: an import started concurrently with close
// either never runs or is waited for: none runs after close returned. Run
// it with -race, which also flags a WaitGroup Add racing its Wait.
func TestImportsCloseRacesStart(t *testing.T) {
	var late atomic.Int32
	for range 2000 {
		im := newImports()
		var closed atomic.Bool
		var wg sync.WaitGroup
		wg.Go(func() {
			im.start("a", func(context.Context) {
				if closed.Load() {
					late.Add(1)
				}
			})
		})
		wg.Go(func() {
			im.close()
			closed.Store(true)
		})
		wg.Wait()
		im.close()
	}
	if n := late.Load(); n > 0 {
		t.Fatalf("%d imports ran after close returned", n)
	}
}

// TestCloseWaitsForInFlightCalls: Close cancels and waits for the calls in
// flight before it disconnects from Ceph, and refuses calls after it.
func TestCloseWaitsForInFlightCalls(t *testing.T) {
	cfg := testConfig(t)
	rt := newRuntimeWith(t, cfg)
	id := newVolumeID(t)
	deleteLater(t, newRuntime(t), id)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	// Another client holds the record's lock: an ExpandVolume waits for it.
	other, _ := testStore(t)
	ns, oid := recordRef(id)
	ioctx, err := other.ioctx(ns)
	if err != nil {
		t.Fatal(err)
	}
	if ret, err := ioctx.LockExclusive(oid, lockName, "someone-else", "test", 20*time.Second, nil); err != nil || ret != 0 {
		t.Fatalf("LockExclusive = %d, %v", ret, err)
	}
	t.Cleanup(func() {
		_, _ = ioctx.Unlock(oid, lockName, "someone-else")
		ioctx.Destroy()
	})
	done := make(chan error, 1)
	go func() {
		_, err := rt.ExpandVolume(context.Background(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: 32 << 20})
		done <- err
	}()
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	rt.Close()
	select {
	case err := <-done:
		expectCode(t, err, codes.Unavailable, "a call cut short by Close")
	default:
		t.Fatal("Close returned while a call was still running against the cluster")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Close took %v: it should cancel the calls it waits for", d)
	}
	_, err = rt.CreateVolume(t.Context(), createReq(newVolumeID(t), 16<<20, nil))
	expectCode(t, err, codes.Unavailable, "a call after Close")
}

// TestNewRemovesLeftoverScratch: a crash in the middle of a qcow2 import
// leaves its scratch file; the next New removes it, and nothing else.
func TestNewRemovesLeftoverScratch(t *testing.T) {
	cfg := testConfig(t)
	leftover := filepath.Join(cfg.StateDir, "import-vol-1-123.qcow2")
	kept := filepath.Join(cfg.StateDir, "notes.qcow2")
	for _, p := range []string{leftover, kept} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	newRuntimeWith(t, cfg)
	if _, err := os.Stat(leftover); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the leftover scratch file is still there (%v)", err)
	}
	if _, err := os.Stat(kept); err != nil {
		t.Fatalf("New removed another file: %v", err)
	}
}
