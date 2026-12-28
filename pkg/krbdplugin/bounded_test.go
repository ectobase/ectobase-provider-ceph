// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// next is the attachment that follows f's on the same host: of the same volume, at epoch.
func (f *unstageFixture) next(epoch int64, mode corev1alpha1.GrantMode) *unstageFixture {
	g := *f
	g.req = fakeReq(f.req.GetVolumeId(), newID("att"), epoch, mode)
	g.req.Host = proto.CloneOf(f.host.incarnation)
	return &g
}

func (f *unstageFixture) stage(t *testing.T) {
	t.Helper()
	if _, err := f.n.Stage(t.Context(), f.req); err != nil {
		t.Fatal(err)
	}
}

func (f *unstageFixture) neverAgain(t *testing.T, when string) {
	t.Helper()
	if _, err := f.n.Stage(t.Context(), f.req); err == nil {
		t.Fatalf("%s: the attachment that ended was staged again", when)
	}
}

func (f *unstageFixture) stateSize(t *testing.T) int64 {
	t.Helper()
	fi, err := os.Stat(filepath.Join(f.dir, stateFile))
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// TestTheStateDoesNotGrow: a disk that comes to its VM again and again leaves one record. What is
// forgotten is never staged again, and never said to be "never staged".
func TestTheStateDoesNotGrow(t *testing.T) {
	f := newUnstageFixture(t)
	f.says(t, flushed, true, f.clients(t), "of the first")
	first, ended, size := f, f, int64(0)
	for epoch := int64(2); epoch < 40; epoch += 2 {
		// One that never was here comes in between.
		f.next(epoch, active).says(t, neverStaged, true, nil, "of one that never came")
		mode := active
		if epoch%4 == 0 {
			mode = target
		}
		g := f.next(epoch+1, mode)
		g.stage(t)
		if mode == target {
			if _, err := g.n.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: g.att(), VolumeId: g.req.GetVolumeId(), Epoch: g.req.GetEpoch()}); err != nil {
				t.Fatal(err)
			}
			g.n.background.Wait()
		}
		clients := g.record().Clients // a target has two
		g.says(t, flushed, true, clients, "of the next")
		g.says(t, flushed, true, clients, "of the next, again")
		if n := len(f.n.records); n != 1 {
			t.Fatalf("after epoch %d the plugin has %d records, want that of the last attachment", epoch+1, n)
		}
		switch now := f.stateSize(t); {
		case size == 0:
			size = now
		case now > size+200: // The numbers get longer, and a target has two clients.
			t.Fatalf("after epoch %d the state has %d bytes, and %d at the beginning", epoch+1, now, size)
		}
		ended = g
	}
	for _, when := range []string{"while it runs", "after its restart"} {
		first.neverAgain(t, when)
		ended.neverAgain(t, when)
		if st := first.says(t, unsure, false, nil, when); st.GetUnsureReason() != corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED {
			t.Fatalf("%s: a forgotten attachment is unsure for the reason %v, which nobody knows", when, st.GetUnsureReason())
		}
		f.restart(t)
		first.n, ended.n = f.n, f.n
	}
	if n := len(f.n.records); n != 1 {
		t.Fatalf("the questions about forgotten attachments left %d records", n)
	}
}

// TestAFailedStageForgetsForGood: what a Stage that then fails forgot stays refused.
func TestAFailedStageForgetsForGood(t *testing.T) {
	f := newUnstageFixture(t)
	f.says(t, flushed, true, f.clients(t), "of the first")
	g := f.next(2, active)
	f.k.set(func() { f.k.mapErr = errors.New("no answer") })
	if _, err := g.n.Stage(t.Context(), g.req); err == nil {
		t.Fatal("Stage without an answer of Ceph is OK")
	}
	f.k.set(func() { f.k.mapErr = nil })
	for range 2 {
		f.neverAgain(t, "after a failed Stage of the next")
		f.says(t, unsure, false, nil, "after a failed Stage of the next")
		f.restart(t)
		g.n = f.n
	}
	g.stage(t)
}

// TestALiveHolderIsNotForgotten: the epoch below which all is forgotten stays below whoever
// still has a device here.
func TestALiveHolderIsNotForgotten(t *testing.T) {
	f := newUnstageFixture(t) // epoch 1, and it stays
	g := f.next(2, target)
	g.stage(t)
	clients := g.clients(t)
	g.says(t, flushed, true, clients, "of a target that never got its Promote")
	h := f.next(3, target)
	h.stage(t)
	f.stage(t)
	g.says(t, flushed, true, clients, "beside the holder that stays")
	g.neverAgain(t, "beside the holder that stays")
	f.says(t, flushed, true, f.clients(t), "of the holder that stayed")
}
