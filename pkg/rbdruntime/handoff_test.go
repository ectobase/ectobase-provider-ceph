// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// The writer handoff (handoff.go) against the test cluster, with librbd
// clients for the hosts: the source writes, holding the image's exclusive
// lock, while the target is staged. krbd, and the plugin's part, are the
// VM tests' (test/endtoend).

// handoffFixture is a volume with a source attachment at epoch 1, its
// librbd client writing and holding the lock, and a read-write target
// published at epoch 2.
type handoffFixture struct {
	rt       *Runtime
	vol      string
	src, tgt string
	srcImg   *rbd.Image
	tgtKey   string
}

func newHandoffFixture(t *testing.T) *handoffFixture {
	t.Helper()
	f := &handoffFixture{rt: newRuntime(t)}
	f.vol, f.src, f.tgt = newReadyVolume(t, f.rt), newAttachmentID(), newAttachmentID()
	pub, err := publish(t, f.rt, publishReq(f.src, f.vol, 1, active))
	if err != nil {
		t.Fatal(err)
	}
	if f.srcImg, err = openAs(t, string(pub.GetConnection().GetCredential()), f.vol); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.srcImg.Close() })
	f.write(t, f.srcImg, "the source", 1)
	if pub, err = publish(t, f.rt, publishReq(f.tgt, f.vol, 2, target)); err != nil {
		t.Fatal(err)
	}
	f.tgtKey = string(pub.GetConnection().GetCredential())
	return f
}

// write writes block n of the image through img, within a bound: a
// blocklisted client's write fails or hangs.
func (f *handoffFixture) write(t *testing.T, img *rbd.Image, who string, n int64) {
	t.Helper()
	if err := tryWrite(img, n); err != nil {
		t.Fatalf("%s's write: %v", who, err)
	}
}

func tryWrite(img *rbd.Image, n int64) error {
	done := make(chan error, 1)
	go func() {
		_, err := img.WriteAt([]byte(strings.Repeat("x", 4096)), n*4096)
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		return errors.New("the write hangs")
	}
}

func (f *handoffFixture) promote(t *testing.T, rt *Runtime) error {
	t.Helper()
	_, err := rt.Promote(t.Context(), promoteReq(f.tgt, f.vol, 2))
	return err
}

// osdCaps returns attachment att's user's osd caps; "" when it is gone.
func osdCaps(t *testing.T, att string) string {
	t.Helper()
	return osdCapsOf(t, rbdconn.User(att, 1))
}

// osdCapsOf returns cephx user's osd caps; "" when it is gone.
func osdCapsOf(t *testing.T, user string) string {
	t.Helper()
	out, info, err := cephtest.Shared(t).Admin(t).MonCommand([]byte(`{"prefix":"auth get","entity":"client.` + user + `","format":"json"}`))
	if err != nil {
		if strings.Contains(err.Error(), "ENOENT") || strings.Contains(info, "failed to find") {
			return ""
		}
		t.Fatalf("auth get: %v (%s)", err, info)
	}
	var users []struct {
		Caps map[string]string `json:"caps"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 {
		t.Fatalf("auth get: %s, %v", out, err)
	}
	return users[0].Caps["osd"]
}

// lockOwners returns the image's exclusive lock owners (client.<gid>).
func (f *handoffFixture) lockOwners(t *testing.T) []string {
	t.Helper()
	ioctx, err := f.rt.cluster.ioctx(f.vol)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	_, lockers, err := imageLockers(ioctx.IOContext)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, c := range lockers {
		out = append(out, c.locker)
	}
	return out
}

// checkHandedOver checks the outcome of a handoff: the source's client is
// cut off and its user gone, the target's user may write, and its client
// writes, taking the lock.
func (f *handoffFixture) checkHandedOver(t *testing.T) {
	t.Helper()
	if err := tryWrite(f.srcImg, 2); err == nil {
		t.Fatal("the source still writes after the handoff")
	}
	if osdCaps(t, f.src) != "" {
		t.Fatal("the source's user still exists")
	}
	if caps := osdCaps(t, f.tgt); !strings.Contains(caps, "allow rwx") {
		t.Fatalf("the target's caps after the handoff: %s", caps)
	}
	img, err := openAs(t, f.tgtKey, f.vol)
	if err != nil {
		t.Fatalf("the target opens the image: %v", err)
	}
	defer func() { _ = img.Close() }()
	f.write(t, img, "the target", 3)
	// The source's client, later, writes no more either.
	if err := tryWrite(f.srcImg, 4); err == nil {
		t.Fatal("the source writes again")
	}
	obs, _, err := f.rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, o := range obs {
		if o.Volume == f.vol && o.Holder == attachmentHolder(f.src) && o.Reason == handoffReason {
			if !o.Installed || !strings.HasPrefix(o.Entry, "addr ") {
				t.Fatalf("obligation %+v: want an installed per-instance entry", o)
			}
			n++
		}
	}
	if n == 0 {
		t.Fatal("no fence obligation cuts the source's client off")
	}
}

// TestHandoffMovesWriterAuthority: the target is authorized with read-only
// caps and takes no lock while the source writes (§4.24 tests 1, 3); its
// Promote cuts the source off per instance, revokes its user, breaks its
// lock and upgrades the target's caps (test 4); a Promote again, as for
// a lost answer, is a no-op (test 5); the source is stale.
func TestHandoffMovesWriterAuthority(t *testing.T) {
	f := newHandoffFixture(t)
	if caps := osdCaps(t, f.tgt); strings.Contains(caps, "rwx") || !strings.Contains(caps, "allow r class-read") {
		t.Fatalf("the staged target's caps: %s, want read-only", caps)
	}
	img, err := openAs(t, f.tgtKey, f.vol)
	if err == nil {
		err = tryWrite(img, 5)
		_ = img.Close()
	}
	if err == nil {
		t.Fatal("the staged target writes")
	}
	owners := f.lockOwners(t)
	f.write(t, f.srcImg, "the source during the prepare", 6)
	if again := f.lockOwners(t); len(owners) != 1 || len(again) != 1 || again[0] != owners[0] {
		t.Fatalf("the lock moved during the prepare: %v, then %v", owners, again)
	}

	if err := f.promote(t, f.rt); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	f.checkHandedOver(t)
	_, seq, err := f.rt.FenceObligations(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.promote(t, f.rt); err != nil {
		t.Fatalf("Promote again (a lost answer): %v", err)
	}
	if _, again, _ := f.rt.FenceObligations(t.Context()); again != seq {
		t.Fatalf("Promote again recorded obligations: seq %d, then %d", seq, again)
	}
	_, err = f.rt.Publish(t.Context(), publishReq(f.src, f.vol, 1, active))
	expectReason(t, err, eristatus.ReasonStaleEpoch, "Publish of the old source")
	_, err = f.rt.AuthorizeHost(t.Context(), bindReq(publishReq(f.src, f.vol, 1, active)))
	expectReason(t, err, eristatus.ReasonStaleEpoch, "AuthorizeHost of the old source")
	pub, err := publishBound(f.rt, publishReq(f.tgt, f.vol, 2, active))
	if err != nil || string(pub.GetConnection().GetCredential()) != f.tgtKey {
		t.Fatalf("Publish and AuthorizeHost of the promoted target as ACTIVE: %v; want its credential", err)
	}
}

// TestHandoffAfterACrash: a provider that dies at any step of the handoff
// (a fault there; then a new provider) finishes it with the next Promote.
// Until then the source is never published again: from the first entry
// on it is cut off for good.
func TestHandoffAfterACrash(t *testing.T) {
	for _, point := range []string{"intent", "excluding", "excluded", "revoked", "unlocked", "granting"} {
		t.Run(point, func(t *testing.T) {
			f := newHandoffFixture(t)
			reset := faults.Set("rbdruntime.handoff."+point, func() error { return errors.New("crash") })
			if err := f.promote(t, f.rt); err == nil {
				t.Fatal("Promote passed its fault")
			}
			reset()
			_, err := f.rt.Publish(t.Context(), publishReq(f.src, f.vol, 1, active))
			expectCode(t, err, codes.Unavailable, "Publish of the source during the handoff")
			_, err = f.rt.AuthorizeHost(t.Context(), bindReq(publishReq(f.src, f.vol, 1, active)))
			expectCode(t, err, codes.Unavailable, "AuthorizeHost of the source during the handoff")
			// A new provider; the old one, whose Promote died, is left
			// idle (its cleanup deletes the volume).
			rt := newRuntime(t)
			f.rt = rt
			if err := f.promote(t, rt); err != nil {
				t.Fatalf("Promote after the crash: %v", err)
			}
			f.checkHandedOver(t)
		})
	}
}

// TestHandoffAbortBeforeTheTransfer: an aborted migration (the target
// unpublished) before the handoff, or after a Promote that stopped before
// it cut anything off, revokes the target only: the source keeps its
// user, its lock and its writes (§4.24 test 7), and is published again.
func TestHandoffAbortBeforeTheTransfer(t *testing.T) {
	for _, crashed := range []bool{false, true} {
		t.Run(map[bool]string{false: "staged", true: "after a Promote's intent"}[crashed], func(t *testing.T) {
			f := newHandoffFixture(t)
			if crashed {
				reset := faults.Set("rbdruntime.handoff.intent", func() error { return errors.New("crash") })
				if err := f.promote(t, f.rt); err == nil {
					t.Fatal("Promote passed its fault")
				}
				reset()
			}
			owners := f.lockOwners(t)
			if err := unpublish(f.rt, f.tgt, f.vol); err != nil {
				t.Fatal(err)
			}
			if osdCaps(t, f.tgt) != "" {
				t.Fatal("the aborted target's user stays")
			}
			if osdCaps(t, f.src) == "" {
				t.Fatal("the abort revoked the source's user")
			}
			f.write(t, f.srcImg, "the source after the abort", 7)
			if again := f.lockOwners(t); len(again) != 1 || again[0] != owners[0] {
				t.Fatalf("the source's lock after the abort: %v, was %v", again, owners)
			}
			if _, err := publishBound(f.rt, publishReq(f.src, f.vol, 1, active)); err != nil {
				t.Fatalf("Publish of the source after the abort: %v", err)
			}
		})
	}
}

// TestHandoffRefusesAForeignLockOwner: a lock owner no old attachment's
// session names fails the Promote (Unavailable) before any credential is
// revoked: the source keeps its user, the target stays read-only.
func TestHandoffRefusesAForeignLockOwner(t *testing.T) {
	f := newHandoffFixture(t)
	c := cephtest.Shared(t)
	// The source closes; an admin client takes the lock.
	_ = f.srcImg.Close()
	conn := c.Admin(t)
	ioctx, err := conn.OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ioctx.Destroy)
	ioctx.SetNamespace(f.vol)
	img, err := rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	if err := img.LockAcquire(rbd.LockModeExclusive); err != nil {
		t.Fatal(err)
	}
	err = f.promote(t, f.rt)
	expectCode(t, err, codes.Unavailable, "Promote with a foreign lock owner")
	if osdCaps(t, f.src) == "" || strings.Contains(osdCaps(t, f.tgt), "rwx") {
		t.Fatal("the refused Promote revoked the source or upgraded the target")
	}
	_ = img.LockRelease()
}

// TestHolderReleasedReleasesTheHandoffObligations (live-migration plan
// LM5): an Unpublish of the retired source without holder_released keeps
// the writer handoff's obligations for an operator; with it (core: the
// cell confirmed the source's teardown after its Unstage) they go, in one
// record transaction, recorded with EvidenceHolderReleased, and a repeat
// is a no-op. A HostLost fence of the volume, and any obligation of the
// same attachment of another reason, stand.
func TestHolderReleasedReleasesTheHandoffObligations(t *testing.T) {
	f := newHandoffFixture(t)
	if err := f.promote(t, f.rt); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	f.checkHandedOver(t)
	if _, err := f.rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{"192.0.2.71"}}); err != nil {
		t.Fatalf("HostLost Fence: %v", err)
	}
	b := f.rt.newFenceBatch(t.Context(), nil, f.vol, "Manual", 1)
	if err := b.add(attachmentHolder(f.src), false, "192.0.2.72:0/7272"); err != nil {
		t.Fatalf("a Manual obligation of the source: %v", err)
	}
	// standing counts the obligations of the volume by kind.
	standing := func() (handoff, other int, seq uint64) {
		t.Helper()
		obs, seq, err := f.rt.FenceObligations(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range obs {
			switch {
			case o.Volume != f.vol:
			case o.Holder == attachmentHolder(f.src) && o.Reason == handoffReason:
				handoff++
			default:
				other++
			}
		}
		return handoff, other, seq
	}
	handoff, other, _ := standing()
	if handoff == 0 || other != 2 {
		t.Fatalf("before the Unpublish: %d handoff and %d other obligations, want some and 2", handoff, other)
	}

	unpublish := func(released bool) {
		t.Helper()
		if _, err := f.rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.src, VolumeId: f.vol, Epoch: 1, HolderReleased: released}); err != nil {
			t.Fatalf("Unpublish (holder_released %v): %v", released, err)
		}
	}
	unpublish(false)
	if h, o, _ := standing(); h != handoff || o != other {
		t.Fatalf("after an Unpublish without holder_released: %d handoff and %d other obligations, want %d and %d", h, o, handoff, other)
	}

	// The source's client goes, as its host's Unstage unmaps it.
	_ = f.srcImg.Close()
	unpublish(true)
	h, o, seq := standing()
	if h != 0 || o != other {
		t.Fatalf("after an Unpublish with holder_released: %d handoff and %d other obligations, want 0 and %d", h, o, other)
	}
	var last releaseRecord
	if err := f.rt.store.withObligations(t.Context(), func(tx *obligationTx) error {
		last = tx.o.Released[len(tx.o.Released)-1]
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if last.Evidence != EvidenceHolderReleased || len(last.Obligations) != handoff || !strings.Contains(last.Note, "holder-released by core") {
		t.Fatalf("the release record %+v, want %d obligations on %s", last, handoff, EvidenceHolderReleased)
	}
	unpublish(true)
	if h, o, again := standing(); h != 0 || o != other || again != seq {
		t.Fatalf("a repeated Unpublish: %d handoff and %d other obligations at seq %d, want 0, %d, %d", h, o, again, other, seq)
	}
}
