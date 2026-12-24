// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// endings are the calls that forget a binding on its host's word: signed is about it.
var endings = map[string]func(t *testing.T, rt *Runtime, bound *volumeruntimev1alpha1.AuthorizeHostRequest, signed []*corev1alpha1.SignedStatement) error{
	"Unpublish": func(t *testing.T, rt *Runtime, bound *volumeruntimev1alpha1.AuthorizeHostRequest, signed []*corev1alpha1.SignedStatement) error {
		resp, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: bound.GetAttachmentId(), VolumeId: bound.GetVolumeId(), Epoch: bound.GetEpoch(), Statements: signed})
		if err == nil && (!resp.GetExcluded() || resp.GetOutcome() != unsure) {
			t.Errorf("released as if its host had let go: %v", resp)
		}
		return err
	},
	"AuthorizeHost on another host": func(t *testing.T, rt *Runtime, bound *volumeruntimev1alpha1.AuthorizeHostRequest, signed []*corev1alpha1.SignedStatement) error {
		next := rebound(bound)
		next.Statements = signed
		_, err := rt.AuthorizeHost(t.Context(), next)
		return err
	},
}

// steps are where a call that cuts off a binding may die: writes says that the old
// client writes on there.
var steps = map[string]bool{"rbdruntime.entries.recorded": true, "rbdruntime.entries.added": false, "rbdruntime.cut.blocked": false, "rbdruntime.cut.revoked": false}

// TestARestartedHostsBindingIsBlockedFirst: the host restarted, and cannot know whether
// every write arrived. Its binding is forgotten, and the next one gets a credential,
// only once every client of the old one is cut off: one may have written on, or have
// writes on their way. A call that dies before leaves the old binding.
func TestARestartedHostsBindingIsBlockedFirst(t *testing.T) {
	for name, end := range endings {
		for step, writes := range steps {
			t.Run(name+" "+step, func(t *testing.T) {
				rt := newRuntime(t)
				id := newReadyVolume(t, rt)
				releaseLater(t, rt, id)
				bound, credential := onHost(t, rt, publishReq(newAttachmentID(), id, 1, active), testHost())
				w, address := writerAs(t, credential, id), addressOf(t, credential)
				signed := saysWhy(t, rt, bound, over)

				reset := faults.Set(step, func() error { return errors.New("the monitors do not answer") })
				t.Cleanup(reset)
				for i, rt := range []*Runtime{rt, newRuntime(t)} {
					if err := end(t, rt, bound, signed); err == nil {
						// The next one may find the block, and go on from there.
						if i > 0 && step == "rbdruntime.entries.added" && blockedNow(t, address) {
							break
						}
						t.Fatal("OK, and the call died before the old binding was seen to be cut off")
					}
					rec, _ := recordOf(t, rt, id)
					if a := rec.Attachments[bound.GetAttachmentId()]; a.Released || a.Binding.Revision != 1 || a.Addresses[0] != address {
						t.Fatalf("the call that died forgot the old binding: %+v", a)
					}
				}
				if err := w.write(); writes && err != nil {
					t.Fatalf("the old client is cut off already (%v): the test shows nothing", err)
				}
				reset()
				if err := end(t, rt, bound, signed); err != nil {
					t.Fatal(err)
				}
				if !blockedNow(t, address) {
					t.Fatal("OK, and the old address is not blocked")
				}
				w.expectCutOff(t, name)
			})
		}
	}
}

// TestAWordAboutAnEarlierBindingEndsNothing: the statement of the host that restarted
// comes again, late, when the attachment is bound to the next host. That one goes on.
func TestAWordAboutAnEarlierBindingEndsNothing(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	bound, _ := onHost(t, rt, publishReq(newAttachmentID(), id, 1, active), testHost())
	signed := saysWhy(t, rt, bound, over)
	next := rebound(bound)
	next.Statements = signed
	credential := authorize(t, rt, next)
	w := writerAs(t, credential, id)
	expectReason(t, endings["Unpublish"](t, rt, bound, signed), eristatus.ReasonReleaseRequired, "Unpublish with the word about the binding before")
	expectReason(t, endings["AuthorizeHost on another host"](t, rt, next, signed), eristatus.ReasonReleaseRequired, "a third binding with the word about the first")
	if err := w.write(); err != nil || blockedNow(t, addressOf(t, credential)) {
		t.Fatalf("the word about the earlier binding cut off the present one: %v", err)
	}
}

// TestABindingIsOfOneGeneration: the same host after a restart is another one. A cell
// that was restored from a backup may bind the attachment to it at a revision that it
// used before. The credential stays with the binding it was made for: late requests of
// the boot before would come from the same address as the clients of this one.
func TestABindingIsOfOneGeneration(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	releaseLater(t, rt, id)
	bound, credential := onHost(t, rt, publishReq(newAttachmentID(), id, 1, active), testHost())
	restarted := proto.CloneOf(bound)
	restarted.Host.Generation = "gen-" + randHex(4)
	resp, err := rt.AuthorizeHost(t.Context(), restarted)
	expectReason(t, err, eristatus.ReasonBindingRevisionConflict, "AuthorizeHost at the same revision for the next boot of the host")
	if len(resp.GetCredential()) != 0 {
		t.Fatal("refused with a credential")
	}
	if again := authorize(t, rt, bound); again != credential {
		t.Fatal("the binding on record has another credential now")
	}
	// It is bound at a newer revision, once the old boot's binding is blocked.
	restarted.BindingRevision++
	restarted.Statements = saysWhy(t, rt, bound, over)
	if next := authorize(t, rt, restarted); addressOf(t, next) == addressOf(t, credential) || !blockedNow(t, addressOf(t, credential)) {
		t.Fatal("the next boot has the address of the one before, or that is not blocked")
	}
}

// TestCutOffCountsOnlyIfTheAddressIsBlocked: the host says that Ceph had cut its client
// off. If the address of its binding is not on the blocklist, something else is wrong,
// and nothing changes. If it is, by whose entry ever, the binding is forgotten with an
// entry of its own: two attachments may have the same IPv4 address by chance, and an
// operator may release the other's entry.
func TestCutOffCountsOnlyIfTheAddressIsBlocked(t *testing.T) {
	for name, end := range endings {
		t.Run(name, func(t *testing.T) {
			rt := newRuntime(t)
			id, other := newReadyVolume(t, rt), newReadyVolume(t, rt)
			releaseLater(t, rt, id)
			bound, credential := onHost(t, rt, publishReq(newAttachmentID(), id, 1, active), testHost())
			w, entry := writerAs(t, credential, id), clientEntry(addressOf(t, credential))
			signed := saysWhy(t, rt, bound, cutOff)
			for range 2 {
				expectReason(t, end(t, rt, bound, signed), eristatus.ReasonReleaseUnsure, "CUT_OFF of a binding that is not blocked")
			}
			if err := w.write(); err != nil || len(obligationsOf(t, rt, id)) != 0 {
				t.Fatalf("CUT_OFF started an exclusion: %v", err)
			}

			// Another volume's attachment with the same address is fenced.
			b := rt.newFenceBatch(t.Context(), nil, other, "HostLost", 1)
			if err := errors.Join(b.addAll([]exclusion{{holder: attachmentHolder("another"), addr: entry}})...); err != nil {
				t.Fatal(err)
			}
			if err := b.establish(); err != nil {
				t.Fatal(err)
			}
			if err := end(t, rt, bound, signed); err != nil {
				t.Fatalf("CUT_OFF of a binding whose address is blocked: %v", err)
			}
			releaseWhere(t, rt.cfg, func(o FenceObligation) bool { return o.Volume == other })
			if obs := obligationsOf(t, rt, id); len(obs) != 1 || obs[0].Entry != "addr "+entry || !blockedNow(t, addressOf(t, credential)) {
				t.Fatalf("after the release of the other's entry: %+v; want one of its own, in effect", obs)
			}
			w.expectCutOff(t, name)
		})
	}
}

// saysWhy is the word of bound's host that it is unsure of the binding, and why.
func saysWhy(t *testing.T, rt *Runtime, bound *volumeruntimev1alpha1.AuthorizeHostRequest, why corev1alpha1.UnsureReason) []*corev1alpha1.SignedStatement {
	t.Helper()
	signed, err := saysOf(rt, bound.GetAttachmentId(), bound.GetVolumeId(), &corev1alpha1.ReleaseStatement{Outcome: unsure, UnsureReason: why})
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

// onHost publishes req and binds it to host, and returns its credential.
func onHost(t *testing.T, rt *Runtime, req *volumeruntimev1alpha1.PublishRequest, host *corev1alpha1.HostIncarnation) (*volumeruntimev1alpha1.AuthorizeHostRequest, string) {
	t.Helper()
	t.Cleanup(func() { _ = unpublish(rt, req.GetAttachmentId(), req.GetVolumeId()) })
	if _, err := rt.Publish(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	bound := bindReq(req)
	bound.Host = proto.CloneOf(host)
	return bound, authorize(t, rt, bound)
}
