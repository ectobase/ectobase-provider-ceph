// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"slices"
	"testing"

	"github.com/ceph/go-ceph/rados"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// lost releases the fixture's target without its host's word.
func (f *handoverFixture) lost(t *testing.T, rt *Runtime) error {
	t.Helper()
	_, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.tgt, VolumeId: f.vol, Epoch: 2})
	return err
}

// reader is a client of the target's host, with its session and its tickets.
func (f *handoverFixture) reader(t *testing.T) *rados.IOContext {
	t.Helper()
	conn, err := cephtest.Shared(t).ConnectWith(f.tgtKey)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	return tenantIOContext(t, conn, f.vol)
}

// TestALostTargetIsReleased: a migration's target whose host is lost is released
// without its word. Its client changes nothing of the volume, before and after.
// Nobody is blocklisted, the source writes all the while and keeps its lock, and
// a target on another host takes the volume over.
func TestALostTargetIsReleased(t *testing.T) {
	f := newHandoverFixture(t)
	listed, owners := blocklistOf(t), f.lockOwners(t)
	client := f.reader(t)
	readerChangesNothing(t, f.rt, f.vol, client)

	stop, wrote := make(chan struct{}), make(chan error, 1)
	go func() {
		n := int64(0)
		for {
			select {
			case <-stop:
				if n < 3 {
					wrote <- errors.New("too few writes to show anything")
				}
				close(wrote)
				return
			default:
			}
			if err := tryWrite(f.srcImg, 8+n%8); err != nil {
				wrote <- err
				return
			}
			n++
		}
	}()
	if err := f.lost(t, f.rt); err != nil {
		t.Fatalf("Unpublish of the lost target: %v", err)
	}
	if left := usersOf(t, f.tgt); len(left) > 0 {
		t.Fatalf("the target's users after its release: %v", left)
	}
	readerChangesNothing(t, f.rt, f.vol, client)
	close(stop)
	if err := <-wrote; err != nil {
		t.Fatalf("the source's writes meanwhile: %v", err)
	}
	if again := f.lockOwners(t); !slices.Equal(again, owners) {
		t.Fatalf("the source's lock: %v, was %v", again, owners)
	}
	if again := blocklistOf(t); !slices.Equal(again, listed) {
		t.Fatalf("the blocklist is %v, was %v", again, listed)
	}
	if err := f.promote(t, f.rt); err == nil {
		t.Fatal("Promote of the released target")
	}

	next := bindReq(publishReq(newAttachmentID(), f.vol, 3, target))
	next.Host.Name, next.Host.Uid = "host-b", "host-b-uid-1"
	t.Cleanup(func() { _ = unpublish(f.rt, next.GetAttachmentId(), f.vol) })
	if _, err := f.rt.Publish(t.Context(), publishReq(next.GetAttachmentId(), f.vol, 3, target)); err != nil {
		t.Fatal(err)
	}
	key := authorize(t, f.rt, next)
	if _, err := f.letGo(t, f.rt); err != nil {
		t.Fatal(err)
	}
	if _, err := f.rt.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{AttachmentId: next.GetAttachmentId(), VolumeId: f.vol, Epoch: 3, Host: next.GetHost(), BindingRevision: 1}); err != nil {
		t.Fatalf("Promote of the next target: %v", err)
	}
	lockerWriter(t, key, f.vol)
}

// TestALostTargetAfterACrash: a provider that died after it recorded the release
// is finished by the next Unpublish, also if a new target waits for its Promote by
// then. Until then nothing brings the target back.
func TestALostTargetAfterACrash(t *testing.T) {
	f := newHandoverFixture(t)
	reset := faults.Set("rbdruntime.release.recorded", func() error { return errors.New("crash") })
	err := f.lost(t, f.rt)
	reset()
	if err == nil {
		t.Fatal("the Unpublish passed its fault")
	}
	if len(usersOf(t, f.tgt)) == 0 {
		t.Fatal("the user is gone before the release is on record")
	}
	f.rt = newRuntime(t)
	if _, err := publishBound(f.rt, publishReq(f.tgt, f.vol, 2, target)); err == nil {
		t.Fatal("the target came back after the crash")
	}
	next := newAttachmentID()
	t.Cleanup(func() { _ = unpublish(f.rt, next, f.vol) })
	if _, err := publish(t, f.rt, publishReq(next, f.vol, 3, target)); err != nil {
		t.Fatal(err)
	}
	if err := f.lost(t, f.rt); err != nil {
		t.Fatalf("Unpublish after the crash: %v", err)
	}
	if left := usersOf(t, f.tgt); len(left) > 0 {
		t.Fatalf("the target's users after the Unpublish was repeated: %v", left)
	}
	f.write(t, f.srcImg, "the source", 2)
}

// TestAPromoteAndTheReleaseOfItsTarget: a Promote that began before the volume's
// lock went to an Unpublish of its target. Whoever is first on record wins, and
// caps that are set after the user went bring nobody back.
func TestAPromoteAndTheReleaseOfItsTarget(t *testing.T) {
	t.Run("the release is first", func(t *testing.T) {
		f, second := newHandoverFixture(t), newRuntime(t)
		if _, err := f.letGo(t, f.rt); err != nil {
			t.Fatal(err)
		}
		f.rt.beforeGrant = func() error {
			f.rt.beforeGrant = nil
			breakVolumeLock(t, f.rt, f.vol)
			if err := f.lost(t, second); err != nil {
				t.Errorf("the Unpublish that overtakes the Promote: %v", err)
			}
			return nil
		}
		if err := f.promote(t, f.rt); err == nil {
			t.Fatal("the Promote that a release overtook is OK")
		}
		if left := usersOf(t, f.tgt); len(left) > 0 {
			t.Fatalf("the late Promote brought back %v", left)
		}
	})
	t.Run("the Promote is first", func(t *testing.T) {
		f, second := newHandoverFixture(t), newRuntime(t)
		releaseLater(t, second, f.vol)
		if _, err := f.letGo(t, f.rt); err != nil {
			t.Fatal(err)
		}
		f.rt.granting = func() {
			f.rt.granting = nil
			breakVolumeLock(t, f.rt, f.vol)
			expectReason(t, f.lost(t, second), eristatus.ReasonReleaseRequired, "Unpublish of a target whose Promote began")
		}
		_ = f.promote(t, f.rt)
		expectReason(t, f.lost(t, second), eristatus.ReasonReleaseRequired, "Unpublish after that Promote")
	})
	t.Run("caps for a user that is gone", func(t *testing.T) {
		f := newHandoverFixture(t)
		image := imageIDOf(t, f.vol)
		if err := f.lost(t, f.rt); err != nil {
			t.Fatal(err)
		}
		// The monitor's own answer: setCaps asks first whether the user is there.
		mon, osd := rbdconn.Caps(f.rt.cfg.Pool, f.vol, ImageName, image, rbdconn.Scope{}, false)
		_, err := f.rt.cluster.mon(map[string]any{"prefix": "auth caps", "entity": "client." + rbdconn.User(f.tgt, 1), "caps": []string{"mon", mon, "osd", osd}})
		if !errors.Is(err, rados.ErrNotFound) {
			t.Fatalf("caps for a deleted user: %v, want ENOENT", err)
		}
		if left := usersOf(t, f.tgt); len(left) > 0 {
			t.Fatalf("the late caps brought back %v", left)
		}
	})
}

// TestALostTargetWhoseAddressesChange: an AuthorizeHost that changes a target's
// addresses gives it a reader's caps again, so one that died, or that is late, does
// not make it a writer.
func TestALostTargetWhoseAddressesChange(t *testing.T) {
	moved := func(f *handoverFixture) *volumeruntimev1alpha1.AuthorizeHostRequest {
		req := bindReq(publishReq(f.tgt, f.vol, 2, target))
		req.Addresses = append(req.Addresses, "192.0.2.141")
		return req
	}
	released := func(t *testing.T, f *handoverFixture, rt *Runtime) {
		t.Helper()
		if rec, _ := recordOf(t, rt, f.vol); !rec.Attachments[f.tgt].RaisePending {
			t.Fatal("no change of the caps is on record: the test shows nothing")
		}
		if err := f.lost(t, rt); err != nil {
			t.Errorf("Unpublish of the lost target: %v", err)
		}
	}
	t.Run("the call died", func(t *testing.T) {
		f := newHandoverFixture(t)
		reset := faults.Set("rbdruntime.grant.given", func() error { return errors.New("crash") })
		_, err := f.rt.AuthorizeHost(t.Context(), moved(f))
		reset()
		if err == nil {
			t.Fatal("the AuthorizeHost passed its fault")
		}
		client := f.reader(t)
		readerChangesNothing(t, f.rt, f.vol, client)
		f.rt = newRuntime(t)
		released(t, f, f.rt)
		readerChangesNothing(t, f.rt, f.vol, client)
		if left := usersOf(t, f.tgt); len(left) > 0 {
			t.Fatalf("the target's users after its release: %v", left)
		}
	})
	t.Run("the call is late", func(t *testing.T) {
		f, second := newHandoverFixture(t), newRuntime(t)
		f.rt.granting = func() {
			f.rt.granting = nil
			breakVolumeLock(t, f.rt, f.vol)
			released(t, f, second)
		}
		if resp, err := f.rt.AuthorizeHost(t.Context(), moved(f)); err == nil || len(resp.GetCredential()) > 0 {
			t.Fatalf("the AuthorizeHost that a release overtook: %v", err)
		}
		if left := usersOf(t, f.tgt); len(left) > 0 {
			t.Fatalf("the late caps brought back %v", left)
		}
	})
}

// TestWhoNeedsTheHostsWord: only a target that no Promote began to raise is
// released without its host's word; a newer binding needs it for such a one too.
func TestWhoNeedsTheHostsWord(t *testing.T) {
	f := newHandoverFixture(t)
	expectReason(t, f.promote(t, f.rt), eristatus.ReasonReleaseRequired, "Promote beside the source")
	next := rebound(bindReq(publishReq(f.tgt, f.vol, 2, target)))
	_, err := f.rt.AuthorizeHost(t.Context(), next)
	expectReason(t, err, eristatus.ReasonReleaseRequired, "a newer binding of the target")
	_, err = f.rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.src, VolumeId: f.vol, Epoch: 1})
	expectReason(t, err, eristatus.ReasonReleaseRequired, "Unpublish of the source")
	if err := f.lost(t, f.rt); err != nil {
		t.Fatalf("Unpublish of the target whose Promote was refused: %v", err)
	}
}

// TestASourceBesideALostTarget: the host of a migration's target is lost once the guest
// has arrived. The Fence for it covers the source too, whose host is alive and says
// later how it ended. Whichever comes first, and wherever the Fence stopped in between,
// both are answered for good, and only the next holder writes. Every block on record is
// in effect once that one has access, and an audit notes it if the Fence had stopped.
func TestASourceBesideALostTarget(t *testing.T) {
	const plain, before, during, after = "flushed", "before the Fence", "rbdruntime.entries.added", "after the Fence"
	words := map[string]func(clients []string) *corev1alpha1.ReleaseStatement{
		plain: func(clients []string) *corev1alpha1.ReleaseStatement {
			return &corev1alpha1.ReleaseStatement{Outcome: flushed, Settled: true, Clients: clients}
		},
		"flushed and nobody left": func([]string) *corev1alpha1.ReleaseStatement {
			return &corev1alpha1.ReleaseStatement{Outcome: flushed, Settled: true, NoClientLeft: true}
		},
		"unsure and nobody left": func([]string) *corev1alpha1.ReleaseStatement {
			return &corev1alpha1.ReleaseStatement{Outcome: unsure, Settled: true, NoClientLeft: true}
		},
	}
	for _, when := range []string{before, "rbdruntime.cut.read", "rbdruntime.entries.recorded", during,
		"rbdruntime.cut.blocked", "rbdruntime.cut.revoked", "rbdruntime.fence.recorded", after} {
		for word, say := range words {
			if word != plain && when != during && when != after {
				continue
			}
			t.Run(when+", "+word, func(t *testing.T) {
				rt := newRuntime(t)
				id := newReadyVolume(t, rt)
				releaseLater(t, rt, id)
				source, sourceKey := onHost(t, rt, publishReq(newAttachmentID(), id, 1, active), testHost())
				img := lockerWriter(t, sourceKey, id)
				arrived, arrivedKey := onHost(t, rt, publishReq(newAttachmentID(), id, 2, target), &corev1alpha1.HostIncarnation{Name: "host-b", Uid: "host-b-uid-1", Generation: "gen-b"})
				connectAs(t, rt, arrivedKey, id)
				promote := func() error {
					_, err := rt.Promote(t.Context(), &volumeruntimev1alpha1.PromoteRequest{AttachmentId: arrived.GetAttachmentId(), VolumeId: id, Epoch: 2, Host: arrived.GetHost(), BindingRevision: 1})
					return err
				}
				expectReason(t, promote(), eristatus.ReasonReleaseRequired, "Promote beside the source")
				clients, err := clientsOf(rt, source.GetAttachmentId(), id)
				if err != nil || len(clients) == 0 {
					t.Fatalf("the source's clients: %v, %v", clients, err)
				}
				unpublishSource := func() error {
					signed, err := saysOf(rt, source.GetAttachmentId(), id, say(clients))
					if err != nil {
						t.Fatal(err)
					}
					_, err = rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: source.GetAttachmentId(), VolumeId: id, Epoch: 1, Statements: signed})
					return err
				}

				switch when {
				case before:
				case after:
					fenceOK(t, rt, hostLost(id, 2), "of the lost target")
				default:
					reset := faults.Set(when, func() error { return errors.New("crash") })
					_, err := rt.Fence(t.Context(), hostLost(id, 2))
					reset()
					if err == nil {
						t.Fatal("the Fence passed its fault")
					}
				}
				if when == after && tryWrite(img, 2) == nil {
					t.Fatal("the source still writes after the Fence")
				}
				// Its client is gone when its host says so.
				_ = img.Close()
				if err := unpublishSource(); err != nil && (word != "unsure and nobody left" || eristatus.Reason(err) != eristatus.ReasonReleaseUnsure) {
					t.Fatalf("Unpublish of the source with its host's word: %v", err)
				}
				fenceOK(t, rt, hostLost(id, 2), "after the source's word")
				if err := unpublishSource(); err != nil {
					t.Fatalf("Unpublish of the source, repeated: %v", err)
				}
				fenceOK(t, rt, hostLost(id, 2), "repeated")

				if err := promote(); err == nil {
					t.Error("the lost target is promoted")
				}
				_, nextKey := onHost(t, rt, publishReq(newAttachmentID(), id, 3, active), &corev1alpha1.HostIncarnation{Name: "host-c", Uid: "host-c-uid-1", Generation: "gen-c"})
				listed := listedUntil(t)
				lockerWriter(t, nextKey, id)
				for who, key := range map[string]string{"source": sourceKey, "target": arrivedKey} {
					if img, err := openAs(t, key, id); err == nil {
						if err := tryWrite(img, 2); err == nil {
							t.Errorf("the %s writes beside the next holder", who)
						}
						_ = img.Close()
					}
				}
				if _, err := rt.AuditFences(t.Context()); err != nil {
					t.Fatal(err)
				}
				o, err := rt.readFenceRecord()
				if err != nil {
					t.Fatal(err)
				}
				for key, e := range o.Entries {
					for _, ref := range e.Refs {
						if ref.Volume == id && (!e.Installed || !untilCephLatest(listed[e.Addr])) {
							t.Errorf("the block %s of %s: noted %v, listed until %v when the next holder got access", key, ref.Holder, e.Installed, listed[e.Addr])
						}
					}
				}
			})
		}
	}
}
