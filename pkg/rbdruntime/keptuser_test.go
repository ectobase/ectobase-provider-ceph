// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/binary"
	"errors"
	"syscall"
	"testing"

	"github.com/ceph/go-ceph/rados"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// A Fence leaves the host its user, to learn with it that it is excluded, and
// nothing else (rbdconn.ExcludedCaps). That the kernel client learns it is the VM
// tests' (TestKrbdExcludedClientLetsGo).

// expectNoAccess checks that a fenced attachment has no user but one that a Fence
// kept.
func expectNoAccess(t *testing.T, att string) {
	t.Helper()
	for _, u := range usersOf(t, att) {
		if caps := osdCapsOf(t, u); !rbdconn.CapsExcluded(caps) {
			t.Fatalf("the user %s of a fenced attachment has the caps %s", u, caps)
		}
	}
}

// expectUseless checks that a new client with credential, which may log in, gets
// at no data of volume id and disturbs nobody. Its caps still hold for the image's
// size, and there it learns that it is blocked: so they refuse the rest, and not its
// address.
func expectUseless(t *testing.T, credential, id, when string) {
	t.Helper()
	conn, err := cephtest.Shared(t).ConnectWith(credential)
	if err != nil {
		return // Its user is gone.
	}
	defer conn.Shutdown()
	ioctx, image := tenantIOContext(t, conn, id), imageIDOf(t, id)
	header, data := "rbd_header."+image, "rbd_data."+image+".0000000000000000"
	if err := askSize(ioctx, header); errno(err) != int(syscall.ESHUTDOWN) {
		t.Errorf("%s: a new client with the fenced credential asks for the image's size: %v, want ESHUTDOWN", when, err)
	}
	for what, f := range map[string]func() error{
		"writes data":     func() error { return ioctx.Write(data, []byte("fenced"), 0) },
		"deletes data":    func() error { return ioctx.Delete(data) },
		"reads data":      func() error { _, err := ioctx.Read(data, make([]byte, 16), 0); return err },
		"writes metadata": func() error { return ioctx.SetOmap(header, map[string][]byte{"size": []byte("0")}) },
		"takes the lock": func() error {
			_, err := ioctx.LockExclusive(header, imageLock, "fenced", "", 0, nil)
			return err
		},
	} {
		if err := f(); !isEPERM(err) {
			t.Errorf("%s: a new client with the fenced credential %s: %v, want EPERM", when, what, err)
		}
	}
	if img, err := openAs(t, credential, id); err == nil {
		_ = img.Close()
		t.Errorf("%s: the fenced credential opens the image", when)
	}
}

// askSize asks the OSD for the image's size, the one thing that rbdconn.ExcludedCaps
// allow.
func askSize(ioctx *rados.IOContext, header string) error {
	const noSnap = ^uint64(0) - 1 // CEPH_NOSNAP
	op := rados.CreateReadOp()
	defer op.Release()
	op.Exec("rbd", "get_size", binary.LittleEndian.AppendUint64(nil, noSnap))
	return op.Operate(ioctx, header, rados.OperationNoFlag)
}

// TestAFencedUserIsUseless: with the credential of a fenced attachment nobody gets
// at the volume, however often the Fence is repeated. The user stays until the
// host's word, or an operator's, ends the exclusion.
func TestAFencedUserIsUseless(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	credential := authorize(t, rt, f.req)
	w := writerAs(t, credential, f.vol)
	for range 2 {
		fence(t, rt, f.vol, "Manual")
		w.expectCutOff(t, "the Fence")
		if caps := osdCaps(t, f.att); !rbdconn.CapsExcluded(caps) {
			t.Fatalf("the fenced user's caps: %q", caps)
		}
		expectUseless(t, credential, f.vol, "after the Fence")
	}
	// The host was not heard yet: it still needs the user.
	if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.att, VolumeId: f.vol, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	rt.reapAll(t.Context())
	if len(usersOf(t, f.att)) != 1 {
		t.Fatal("the Unpublish without a statement deleted the user")
	}
	expectUseless(t, credential, f.vol, "after the Unpublish")
}

// TestALateRaiseGivesAFencedHostNothing: a call that gives a user more caps lost
// the volume's lock, a Fence came and answered, and the call goes on. Nothing
// conditional stops it at the monitors, so a Fence keeps no user of such a call.
func TestALateRaiseGivesAFencedHostNothing(t *testing.T) {
	overtake := func(t *testing.T, first, second *Runtime, id string, upTo int64) {
		t.Helper()
		releaseLater(t, second, id)
		first.granting = func() {
			first.granting = nil
			breakVolumeLock(t, first, id)
			if _, err := second.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: "Manual"}); err != nil {
				t.Errorf("the Fence that overtakes the call: %v", err)
			}
		}
	}
	t.Run("Promote", func(t *testing.T) {
		f, second := newHandoverFixture(t), newRuntime(t)
		if _, err := f.letGo(t, f.rt); err != nil {
			t.Fatal(err)
		}
		overtake(t, f.rt, second, f.vol, 2)
		if err := f.promote(t, f.rt); err == nil {
			t.Fatal("the Promote that a Fence overtook is OK")
		}
		expectNoAccess(t, f.tgt)
		expectUseless(t, f.tgtKey, f.vol, "after the late Promote")
	})
	t.Run("AuthorizeHost with other addresses", func(t *testing.T) {
		first, second := newRuntime(t), newRuntime(t)
		f := newBoundFixture(t, first)
		credential := authorize(t, first, f.req)
		overtake(t, first, second, f.vol, 1)
		f.req.Addresses = append(f.req.Addresses, "192.0.2.140")
		if resp, err := first.AuthorizeHost(t.Context(), f.req); err == nil || len(resp.GetCredential()) > 0 {
			t.Fatalf("the AuthorizeHost that a Fence overtook: %v", err)
		}
		expectNoAccess(t, f.att)
		expectUseless(t, credential, f.vol, "after the late AuthorizeHost")
	})
	t.Run("a raise that ended", func(t *testing.T) {
		// Else no Fence would keep a user of a migration target.
		f := newHandoverFixture(t)
		releaseLater(t, f.rt, f.vol)
		if _, err := f.letGo(t, f.rt); err != nil {
			t.Fatal(err)
		}
		if err := f.promote(t, f.rt); err != nil {
			t.Fatal(err)
		}
		if _, err := f.rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: f.vol, UpToEpoch: 2, Reason: "Manual"}); err != nil {
			t.Fatal(err)
		}
		if caps := osdCaps(t, f.tgt); !rbdconn.CapsExcluded(caps) {
			t.Fatalf("the promoted target's caps after its Fence: %q", caps)
		}
	})
}

// TestTheUserGoesBeforeItsEntry: whoever ends the exclusion, the fenced user is
// deleted first. A crash in between leaves the entry and its obligation, and the
// call repeated ends both.
func TestTheUserGoesBeforeItsEntry(t *testing.T) {
	for who, end := range map[string]func(t *testing.T, rt *Runtime, f *boundFixture) error{
		"the host's word": func(t *testing.T, rt *Runtime, f *boundFixture) error {
			signed, err := saysOf(rt, f.att, f.vol, &corev1alpha1.ReleaseStatement{Outcome: unsure, Settled: true, NoClientLeft: true})
			if err != nil {
				t.Fatal(err)
			}
			_, err = rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.att, VolumeId: f.vol, Epoch: 1, Statements: signed})
			return err
		},
		"an operator": func(t *testing.T, rt *Runtime, f *boundFixture) error {
			_, seq, err := rt.FenceObligations(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, o := range obligationsOf(t, rt, f.vol) {
				ids = append(ids, o.ID)
			}
			_, err = rt.ReleaseFence(t.Context(), FenceRelease{Obligations: ids, AsOf: seq, Evidence: EvidenceUnmapped, Note: "test"})
			return err
		},
	} {
		t.Run(who, func(t *testing.T) {
			rt := newRuntime(t)
			f := newBoundFixture(t, rt)
			releaseLater(t, rt, f.vol)
			credential := authorize(t, rt, f.req)
			writerAs(t, credential, f.vol)
			fence(t, rt, f.vol, "Manual")
			listed := func() bool { return blockedNow(t, addressOf(t, credential)) }
			reset := faults.Set("rbdruntime.release.deleted", func() error {
				if !listed() {
					t.Error("the entry went before the user")
				}
				return errors.New("crash")
			})
			err := end(t, rt, f)
			reset()
			if err == nil {
				t.Fatal("the release passed its fault")
			}
			if len(usersOf(t, f.att)) != 0 || !listed() || len(obligationsOf(t, rt, f.vol)) == 0 {
				t.Fatalf("after the crash: users %v, listed %v, obligations %v", usersOf(t, f.att), listed(), obligationsOf(t, rt, f.vol))
			}
			if err := end(t, newRuntime(t), f); err != nil {
				t.Fatalf("the release repeated: %v", err)
			}
			if listed() || len(obligationsOf(t, rt, f.vol)) != 0 {
				t.Fatal("the release repeated left the exclusion")
			}
		})
	}
}

// TestAFencedUserWithoutAClientGoes: a holder of which nobody saw a client is cut off
// like any other. The user goes with the host's word that nothing was ever staged,
// and the entry stays for as long as nobody says that no client is left.
func TestAFencedUserWithoutAClientGoes(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	authorize(t, rt, f.req)
	fence(t, rt, f.vol, "Manual")
	if len(usersOf(t, f.att)) != 1 || len(obligationsOf(t, rt, f.vol)) != 1 {
		t.Fatalf("users %v, obligations %v; want one of each", usersOf(t, f.att), obligationsOf(t, rt, f.vol))
	}
	signed, err := says(rt, f.att, f.vol, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: f.att, VolumeId: f.vol, Epoch: 1, Statements: signed}); err != nil {
		t.Fatal(err)
	}
	if users := usersOf(t, f.att); len(users) != 0 {
		t.Fatalf("users %v after the host's word", users)
	}
	if len(obligationsOf(t, rt, f.vol)) != 1 {
		t.Fatal("a word without no_client_left ended the block")
	}
}
