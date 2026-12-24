// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// deadOwner is a client with credential that took the lock of volume id's image,
// and is gone without giving it back. It returns the client's name.
func deadOwner(t *testing.T, rt *Runtime, credential, id string) string {
	t.Helper()
	user, key, _ := strings.Cut(credential, ":")
	conn, err := cephtest.Shared(t).ConnectAs(user, key)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Shutdown()
	return takeLock(t, rt, conn, id)
}

// takeLock takes the lock of volume id's image with conn, and returns the owner's
// name.
func takeLock(t *testing.T, rt *Runtime, conn *rados.Conn, id string) string {
	t.Helper()
	ioctx := tenantIOContext(t, conn, id)
	header := "rbd_header." + imageIDOf(t, id)
	if ret, err := ioctx.LockExclusive(header, imageLock, "auto 1", "", 0, nil); err != nil || ret != 0 {
		t.Fatalf("taking the image's lock: %d, %v", ret, err)
	}
	admin, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Destroy()
	_, owners, err := imageLockers(admin.IOContext)
	if err != nil || len(owners) != 1 {
		t.Fatalf("the lock's owners: %+v, %v", owners, err)
	}
	name, err := canonAddr(owners[0].addr)
	if err != nil {
		t.Fatal(err)
	}
	return name
}

func ownersOf(t *testing.T, rt *Runtime, id string) []string {
	t.Helper()
	return (&handoverFixture{rt: rt, vol: id}).lockOwners(t)
}

// TestADeadClientsLockGoesWithItsRelease: the client of a released attachment left
// the image's lock behind. It is broken once its user is deleted, whatever died in
// between, and before the answer, as the next client maps the volume then. Nobody is
// blocklisted for it.
func TestADeadClientsLockGoesWithItsRelease(t *testing.T) {
	for _, crash := range []string{"", "rbdruntime.release.recorded", "rbdruntime.release.deleted"} {
		t.Run("crash "+crash, func(t *testing.T) {
			f := newHandoverFixture(t)
			clients, err := clientsOf(f.rt, f.src, f.vol)
			if err != nil {
				t.Fatal(err)
			}
			_ = f.srcImg.Close()
			listed := blocklistOf(t)
			clients = append(clients, deadOwner(t, f.rt, f.srcKey, f.vol))
			signed, err := says(f.rt, f.src, f.vol, flushed, true, clients...)
			if err != nil {
				t.Fatal(err)
			}
			unpub := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.src, VolumeId: f.vol, Epoch: 1, Statements: signed}
			if crash != "" {
				reset := faults.Set(crash, func() error { return errors.New("crash") })
				_, err := f.rt.Unpublish(t.Context(), unpub)
				reset()
				if err == nil {
					t.Fatal("the Unpublish passed its fault")
				}
				if len(ownersOf(t, f.rt, f.vol)) != 1 {
					t.Fatal("the lock is broken before the release is on record and the user is gone")
				}
				f.rt, unpub.Statements = newRuntime(t), nil
			}
			if _, err := f.rt.Unpublish(t.Context(), unpub); err != nil {
				t.Fatal(err)
			}
			if left := usersOf(t, f.src); len(left) > 0 {
				t.Errorf("the source's users: %v", left)
			}
			if owners := ownersOf(t, f.rt, f.vol); len(owners) > 0 {
				t.Fatalf("the lock's owners after the release: %v", owners)
			}
			if err := f.promote(t, f.rt); err != nil {
				t.Fatal(err)
			}
			f.targetWrites(t)
			if again := blocklistOf(t); !slices.Equal(again, listed) {
				t.Fatalf("the blocklist is %v, was %v", again, listed)
			}
		})
	}
	t.Run("a newer binding", func(t *testing.T) {
		rt := newRuntime(t)
		f := newBoundFixture(t, rt)
		dead := deadOwner(t, rt, authorize(t, rt, f.req), f.vol)
		next := rebound(f.req)
		var err error
		if next.Statements, err = says(rt, f.att, f.vol, flushed, true, dead); err != nil {
			t.Fatal(err)
		}
		lockerWriter(t, authorize(t, rt, next), f.vol)
	})
}

// TestAReleaseLeavesAnothersLock: only the lock of a client that the host let go of
// is broken: not that of one that it does not name, nor of one that took the lock
// since.
func TestAReleaseLeavesAnothersLock(t *testing.T) {
	release := func(t *testing.T, f *handoverFixture, clients ...string) {
		t.Helper()
		signed, err := saysOf(f.rt, f.src, f.vol, &corev1alpha1.ReleaseStatement{Outcome: flushed, Settled: true, Clients: clients, NoClientLeft: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.src, VolumeId: f.vol, Epoch: 1, Statements: signed}); err != nil {
			t.Fatal(err)
		}
	}
	setup := func(t *testing.T) *handoverFixture {
		t.Helper()
		f := newHandoverFixture(t)
		_ = f.srcImg.Close()
		t.Cleanup(func() { f.breakLock(t) })
		return f
	}
	t.Run("not named", func(t *testing.T) {
		f := setup(t)
		takeLock(t, f.rt, cephtest.Shared(t).Admin(t), f.vol)
		owners := f.lockOwners(t)
		release(t, f)
		if again := f.lockOwners(t); !slices.Equal(again, owners) {
			t.Fatalf("the lock's owners %v, were %v", again, owners)
		}
	})
	t.Run("taken since", func(t *testing.T) {
		f := setup(t)
		dead := deadOwner(t, f.rt, f.srcKey, f.vol)
		var owners []string
		reset := faults.Set("rbdruntime.release.recorded", func() error {
			f.breakLock(t)
			deadOwner(t, f.rt, f.srcKey, f.vol)
			owners = f.lockOwners(t)
			return nil
		})
		defer reset()
		release(t, f, dead)
		if again := f.lockOwners(t); len(owners) != 1 || !slices.Equal(again, owners) {
			t.Fatalf("the lock's owners %v, were %v", again, owners)
		}
	})
}

// TestAStatementNamesALivingWriter: a host may say of any client that it is gone,
// also of the volume's running writer. That one keeps the image's lock, and writes
// on.
func TestAStatementNamesALivingWriter(t *testing.T) {
	// writer is a client of the target, promoted, that has the lock.
	writer := func(t *testing.T, f *handoverFixture) (*rbd.Image, []string) {
		t.Helper()
		img, err := openAs(t, f.tgtKey, f.vol)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = img.Close() })
		f.write(t, img, "the target", 3)
		return img, nameOwners(t, f.rt, f.vol)
	}
	stays := func(t *testing.T, f *handoverFixture, img *rbd.Image, names []string) {
		t.Helper()
		if again := nameOwners(t, f.rt, f.vol); len(names) != 1 || !slices.Equal(again, names) {
			t.Fatalf("the lock's owners %v, were %v", again, names)
		}
		f.write(t, img, "the living writer", 4)
	}
	unpublish := func(t *testing.T, f *handoverFixture, att string, epoch int64, clients ...string) {
		t.Helper()
		signed, err := saysOf(f.rt, att, f.vol, &corev1alpha1.ReleaseStatement{Outcome: flushed, Settled: true, Clients: clients, NoClientLeft: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: att, VolumeId: f.vol, Epoch: epoch, Statements: signed}); err != nil {
			t.Fatal(err)
		}
	}
	edit := func(t *testing.T, f *handoverFixture, change func(*record)) {
		t.Helper()
		if err := f.rt.store.withLock(t.Context(), f.vol, func(l *locked) error { change(l.rec); return l.save(l.rec) }); err != nil {
			t.Fatal(err)
		}
	}

	for _, begun := range []bool{false, true} {
		t.Run(fmt.Sprintf("the source, by its target, a Promote begun %v", begun), func(t *testing.T) {
			f := newHandoverFixture(t)
			names := nameOwners(t, f.rt, f.vol)
			// No call leaves both with the right to write: the guard is for a bug.
			edit(t, f, func(rec *record) { rec.Attachments[f.tgt].UpgradeBegun = begun })
			unpublish(t, f, f.tgt, 2, names...)
			stays(t, f, f.srcImg, names)
		})
	}
	t.Run("the target, by a repeated release of the source", func(t *testing.T) {
		f := newHandoverFixture(t)
		if _, err := f.letGo(t, f.rt); err != nil {
			t.Fatal(err)
		}
		if err := f.promote(t, f.rt); err != nil {
			t.Fatal(err)
		}
		img, names := writer(t, f)
		unpublish(t, f, f.src, 1, names...)
		stays(t, f, img, names)
	})
	t.Run("the target, by a release that a crash left unfinished", func(t *testing.T) {
		f := newHandoverFixture(t)
		if _, err := f.letGo(t, f.rt); err != nil {
			t.Fatal(err)
		}
		if err := f.promote(t, f.rt); err != nil {
			t.Fatal(err)
		}
		img, names := writer(t, f)
		admin, err := f.rt.cluster.ioctx(f.vol)
		if err != nil {
			t.Fatal(err)
		}
		defer admin.Destroy()
		_, owners, err := imageLockers(admin.IOContext)
		if err != nil || len(owners) != 1 {
			t.Fatalf("the lock's owners: %+v, %v", owners, err)
		}
		edit(t, f, func(rec *record) {
			rec.Attachments[f.src].DeadLocks = []lockOwner{{Locker: owners[0].locker, Cookie: owners[0].cookie, Addr: owners[0].addr}}
			rec.Attachments[f.tgt].Clients = names
		})
		if err := f.rt.tidyVolume(t.Context(), f.vol); err != nil {
			t.Fatal(err)
		}
		stays(t, f, img, names)
		if rec, _ := recordOf(t, f.rt, f.vol); rec.unfinished() {
			t.Error("the release stays unfinished")
		}
	})
}

// nameOwners are the clients that own the lock of volume id's image, as a statement
// names them.
func nameOwners(t *testing.T, rt *Runtime, id string) (names []string) {
	t.Helper()
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	_, owners, err := imageLockers(ioctx.IOContext)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range owners {
		name, err := canonAddr(c.addr)
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	return names
}

// breakLock breaks the image's exclusive lock, whoever has it.
func (f *handoverFixture) breakLock(t *testing.T) {
	t.Helper()
	ioctx, err := f.rt.cluster.ioctx(f.vol)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	header, owners, err := imageLockers(ioctx.IOContext)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range owners {
		if err := breakLock(ioctx.IOContext, header, c); err != nil {
			t.Fatal(err)
		}
	}
}
