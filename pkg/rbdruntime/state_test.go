// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/subject"
)

// newNamespace creates a volume namespace, removed when the test ends.
func newNamespace(t *testing.T, c *cluster, s *store) string {
	t.Helper()
	id := newVolumeID(t)
	if err := c.ensureNamespace(id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dropVolume(t, c, s, id) })
	return id
}

func TestRecordRoundTrip(t *testing.T) {
	c, s := testStore(t)
	id := newNamespace(t, c, s)

	tr := subject.NewTracker(subject.BackendTier)
	if err := tr.Acquire(id, "att-1", 1, subject.Active); err != nil {
		t.Fatal(err)
	}
	if err := tr.Fence(id, 1); err != nil {
		t.Fatal(err)
	}
	want := &record{
		Requested:      1 << 20,
		Size:           2 << 20,
		Source:         &sourceID{Reference: "registry.example.com/disks/a:1", Digest: "sha256:0123"},
		Phase:          phaseFailed,
		Message:        "importing registry.example.com/disks/a:1: too large",
		Reason:         eristatus.ReasonSourceTooLarge,
		ImportAttempts: 2,
		Attachments:    map[string]*attachment{"att-1": {Epoch: 1, Mode: subject.Active}},
	}
	want.setTracker(tr, id)

	err := s.withLock(t.Context(), id, func(l *locked) error {
		if l.rec != nil {
			return errors.New("a new namespace already has a record")
		}
		return l.save(want)
	})
	if err != nil {
		t.Fatal(err)
	}
	var got *record
	if err := s.withLock(t.Context(), id, func(l *locked) error { got = l.rec; return nil }); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("read back %+v, want %+v", got, want)
	}
	restored, err := got.tracker(id)
	if err != nil {
		t.Fatal(err)
	}
	if r := eristatus.Reason(restored.Acquire(id, "att-2", 1, subject.Active)); r != eristatus.ReasonFenced {
		t.Fatalf("the restored tracker answered %q at the fenced epoch, want FENCED", r)
	}
}

func TestWithLockOfAnUnknownVolume(t *testing.T) {
	_, s := testStore(t)
	called := false
	err := s.withLock(t.Context(), newVolumeID(t), func(*locked) error { called = true; return nil })
	if !errors.Is(err, errNoVolume) || called {
		t.Fatalf("withLock of an unknown volume = %v (fn called: %v), want errNoVolume without a call", err, called)
	}
}

func TestWithLockSerializesUpdates(t *testing.T) {
	c, s := testStore(t)
	id := newNamespace(t, c, s)
	if err := s.withLock(t.Context(), id, func(l *locked) error { return l.save(&record{Phase: phaseReady}) }); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			for range 15 {
				err := s.withLock(context.Background(), id, func(l *locked) error {
					l.rec.ImportAttempts++
					return l.save(l.rec)
				})
				if err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var n int
	_ = s.withLock(t.Context(), id, func(l *locked) error { n = l.rec.ImportAttempts; return nil })
	if n != 30 {
		t.Fatalf("30 locked increments counted %d: updates were lost", n)
	}
}

func TestWithLockWaitsForAnotherHolder(t *testing.T) {
	c, s := testStore(t)
	id := newNamespace(t, c, s)
	ioctx, err := c.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ret, err := ioctx.LockExclusive(stateObject, lockName, "someone-else", "test", 20*time.Second, nil)
	if err != nil || ret != 0 {
		t.Fatalf("LockExclusive = %d, %v", ret, err)
	}

	s.timeout = 300 * time.Millisecond
	called := false
	err = s.withLock(t.Context(), id, func(*locked) error { called = true; return nil })
	if status.Code(err) != codes.Unavailable || called {
		t.Fatalf("withLock while another cookie holds the lock = %v (fn called: %v), want Unavailable", err, called)
	}

	if _, err := ioctx.Unlock(stateObject, lockName, "someone-else"); err != nil {
		t.Fatal(err)
	}
	if err := s.withLock(t.Context(), id, func(*locked) error { return nil }); err != nil {
		t.Fatalf("withLock after the other holder unlocked: %v", err)
	}
}

func TestImagesAndNamespaces(t *testing.T) {
	c, s := testStore(t)
	id := newNamespace(t, c, s)
	if err := c.ensureNamespace(id); err != nil {
		t.Fatalf("ensureNamespace of an existing namespace: %v", err)
	}
	ioctx, err := c.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	for _, size := range []int64{8 << 20, 16 << 20} {
		if err := createImage(ioctx, size); err != nil {
			t.Fatalf("createImage(%d): %v", size, err)
		}
	}
	img, err := rbd.OpenImageReadOnly(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := img.GetSize()
	features, _ := img.GetFeatures()
	_ = img.Close()
	if got != 16<<20 {
		t.Fatalf("the recreated image is %d bytes, want %d", got, 16<<20)
	}
	if features&imageFeatures != imageFeatures {
		t.Fatalf("image features %#x lack %#x", features, imageFeatures)
	}
	if err := resizeImage(ioctx, 32<<20); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := removeImage(ioctx); err != nil {
			t.Fatalf("removeImage (idempotent): %v", err)
		}
	}
	other := newVolumeID(t)
	if err := c.removeNamespace(other); err != nil {
		t.Fatalf("removeNamespace of a missing namespace: %v", err)
	}
}
