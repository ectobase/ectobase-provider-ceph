// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ceph/go-ceph/rados"

	"github.com/ectobase/ectobase/eri/eristatus"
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
	user, key, _ := strings.Cut(f.tgtKey, ":")
	conn, err := cephtest.Shared(t).ConnectAs(user, key)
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
		mon, osd := rbdconn.Caps(f.rt.cfg.Pool, f.vol, ImageName, image, nil, false)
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
