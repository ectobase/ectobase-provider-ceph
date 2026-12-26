// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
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

	rc, err := (&record{}).subject(id)
	if err != nil {
		t.Fatal(err)
	}
	d := newDelegation("cell-1")
	pub := cellPublish(id, d, 11)
	if err := errors.Join(rc.Delegate(d), rc.Acquire(pub)); err != nil {
		t.Fatal(err)
	}
	if _, err := rc.Fence(&volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 11, Delegation: refOf(d)}); err != nil {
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
		Attachments:    map[string]*attachment{pub.GetAttachmentId(): {Epoch: 11, Mode: subject.Active}},
		Tracker:        rc.State(),
	}

	err = s.withLock(t.Context(), id, func(l *locked) error {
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
	restored, err := got.subject(id)
	if err != nil {
		t.Fatal(err)
	}
	if r := eristatus.Reason(restored.Acquire(pub)); r != eristatus.ReasonFenced {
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
	ns, oid := recordRef(id)
	ioctx, err := c.ioctx(ns)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ret, err := ioctx.LockExclusive(oid, lockName, "someone-else", "test", 20*time.Second, nil)
	if err != nil || ret != 0 {
		t.Fatalf("LockExclusive = %d, %v", ret, err)
	}

	s.timeout = 300 * time.Millisecond
	called := false
	err = s.withLock(t.Context(), id, func(*locked) error { called = true; return nil })
	if status.Code(err) != codes.Unavailable || called {
		t.Fatalf("withLock while another cookie holds the lock = %v (fn called: %v), want Unavailable", err, called)
	}

	if _, err := ioctx.Unlock(oid, lockName, "someone-else"); err != nil {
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
		if err := createImage(ioctx.IOContext, size); err != nil {
			t.Fatalf("createImage(%d): %v", size, err)
		}
	}
	img, err := rbd.OpenImageReadOnly(ioctx.IOContext, ImageName, rbd.NoSnapshot)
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
	if _, err := resizeImage(ioctx.IOContext, 32<<20); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := removeImage(ioctx.IOContext); err != nil {
			t.Fatalf("removeImage (idempotent): %v", err)
		}
	}
	other := newVolumeID(t)
	if err := c.removeNamespace(other); err != nil {
		t.Fatalf("removeNamespace of a missing namespace: %v", err)
	}
}

// TestWithLockHoldsPastTheLockDuration: a call that runs longer than the
// cls_lock's duration keeps the lock (it is renewed), so a second client
// waits for it and no update is lost.
func TestWithLockHoldsPastTheLockDuration(t *testing.T) {
	c, a := testStore(t)
	_, b := testStore(t) // a second rados client
	id := newNamespace(t, c, a)
	if err := a.withLock(t.Context(), id, func(l *locked) error { return l.save(&record{Phase: phaseReady}) }); err != nil {
		t.Fatal(err)
	}
	a.duration = time.Second
	inside := make(chan struct{})
	errs := make(chan error, 2)
	go func() {
		errs <- a.withLock(context.Background(), id, func(l *locked) error {
			n := l.rec.ImportAttempts
			close(inside)
			time.Sleep(3 * a.duration)
			l.rec.ImportAttempts = n + 1
			return l.save(l.rec)
		})
	}()
	<-inside
	errs <- b.withLock(context.Background(), id, func(l *locked) error {
		l.rec.ImportAttempts++
		return l.save(l.rec)
	})
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("an update failed: %v", err)
		}
	}
	var n int
	_ = b.withLock(t.Context(), id, func(l *locked) error { n = l.rec.ImportAttempts; return nil })
	if n != 2 {
		t.Fatalf("two locked increments by two clients counted %d: an update was lost", n)
	}
}

// TestSaveRefusesAfterTheLockWasLost: when another client took the lock
// and wrote the record (here: broke the lock), the holder's save fails
// instead of overwriting that write.
func TestSaveRefusesAfterTheLockWasLost(t *testing.T) {
	c, a := testStore(t)
	cb, b := testStore(t)
	id := newNamespace(t, c, a)
	if err := a.withLock(t.Context(), id, func(l *locked) error { return l.save(&record{Phase: phaseReady}) }); err != nil {
		t.Fatal(err)
	}
	err := a.withLock(t.Context(), id, func(l *locked) error {
		ns, oid := recordRef(id)
		ioctx, err := cb.ioctx(ns)
		if err != nil {
			return err
		}
		defer ioctx.Destroy()
		info, err := ioctx.ListLockers(oid, lockName)
		if err != nil || info.NumLockers != 1 {
			return fmt.Errorf("listing the lockers: %v, %v", info, err)
		}
		if _, err := ioctx.BreakLock(oid, lockName, info.Clients[0], info.Cookies[0]); err != nil {
			return err
		}
		if err := b.withLock(t.Context(), id, func(l *locked) error {
			l.rec.Message = "written by b"
			return l.save(l.rec)
		}); err != nil {
			return err
		}
		l.rec.Message = "written by a"
		return l.save(l.rec)
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("saving after the lock was broken and the record rewritten = %v, want Unavailable", err)
	}
	var msg string
	_ = b.withLock(t.Context(), id, func(l *locked) error { msg = l.rec.Message; return nil })
	if msg != "written by b" {
		t.Fatalf("the record says %q: b's update was lost", msg)
	}
}

// TestReadRecordRefusesAnotherVersion: a record of another format version
// is an error, not a record read with fields missing.
func TestReadRecordRefusesAnotherVersion(t *testing.T) {
	c, s := testStore(t)
	id := newNamespace(t, c, s)
	ns, oid := recordRef(id)
	ioctx, err := c.ioctx(ns)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	if err := ioctx.WriteFull(oid, []byte(`{"version":1,"requested":1,"size":1,"phase":"READY"}`)); err != nil {
		t.Fatal(err)
	}
	called := false
	err = s.withLock(t.Context(), id, func(*locked) error { called = true; return nil })
	if err == nil || called || !strings.Contains(err.Error(), "version 1") {
		t.Fatalf("withLock of a version 1 record = %v (fn called: %v), want an error", err, called)
	}
	// Clean up the record by hand: the store cannot read it.
	if err := ioctx.Delete(oid); err != nil {
		t.Fatal(err)
	}
}

// TestARecordIsReadWhole: whoever reads a record without its lock, while another
// provider makes it longer, gets the old one or the new one, never the start of one.
func TestARecordIsReadWhole(t *testing.T) {
	c, s := testStore(t)
	id := newNamespace(t, c, s)
	ioctx, err := c.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	writer, err := c.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Destroy()
	const oid = "growing"
	sizes := []int{1, 5000, 20000, 64<<10 - 1, 70000}
	content := func(i int) []byte { return bytes.Repeat([]byte{byte(i)}, sizes[i]) }
	stop, wrote := make(chan struct{}), make(chan error, 1)
	if err := writer.WriteFull(oid, content(0)); err != nil {
		t.Fatal(err)
	}
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				wrote <- nil
				return
			default:
			}
			if err := writer.WriteFull(oid, content(i%len(sizes))); err != nil {
				wrote <- err
				return
			}
		}
	}()
	seen := map[int]int{}
	for range 1000 {
		b, _, err := readObject(ioctx.IOContext, oid)
		if err != nil {
			t.Error(err)
			break
		}
		if want := sizes[b[0]]; len(b) != want {
			t.Errorf("read %d bytes of a record of %d", len(b), want)
			break
		}
		seen[len(b)]++
	}
	close(stop)
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	if len(seen) < 3 {
		t.Errorf("read only the sizes %v: the test shows nothing", seen)
	}
	if err := writer.WriteFull(oid, make([]byte, 300<<10)); err != nil {
		t.Fatal(err)
	}
	if b, _, err := readObject(ioctx.IOContext, oid); err != nil || len(b) != 300<<10 {
		t.Errorf("a long record: read %d bytes, %v", len(b), err)
	}
	if _, _, err := readObject(ioctx.IOContext, "missing"); !errors.Is(err, rados.ErrNotFound) {
		t.Errorf("reading a missing object: %v", err)
	}
}
