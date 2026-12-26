// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"testing"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
	"github.com/ectobase/ectobase/pkg/ocidisk/ocidisktest"
)

const (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
)

// newReadyVolume is newFreeVolume, delegated to the cell.
func newReadyVolume(t testing.TB, rt *Runtime) string {
	t.Helper()
	id := newFreeVolume(t, rt)
	giveCell(t, rt, id)
	return id
}

// newFreeVolume creates an unsourced 16 MiB volume, deleted when the test
// ends.
func newFreeVolume(t testing.TB, rt *Runtime) string {
	t.Helper()
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(context.Background(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	deleteLater(t, rt, id)
	return id
}

// testHostAddr is where the test's clients connect from, and testHost the
// host the helpers bind an attachment to.
const testHostAddr = "127.0.0.1"

func testHost() *corev1alpha1.HostIncarnation {
	return &corev1alpha1.HostIncarnation{Name: "host-a", Uid: "host-a-uid-1", Generation: "gen-a"}
}

// bindReq is the first binding, to testHost, of the attachment req
// publishes.
func bindReq(req *volumeruntimev1alpha1.PublishRequest) *volumeruntimev1alpha1.AuthorizeHostRequest {
	return &volumeruntimev1alpha1.AuthorizeHostRequest{
		AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch(), Mode: req.GetMode(), ReadOnly: req.GetReadOnly(),
		Host: testHost(), Addresses: []string{testHostAddr}, CellUid: req.GetDelegation().GetCellUid(), InstanceUid: "instance-1", MachineEpoch: 7, BindingRevision: 1,
		Delegation: req.GetDelegation(),
	}
}

// publishBound publishes req, authorizes testHost for it, and returns the
// connection as core hands it to the host: with the credential.
func publishBound(rt *Runtime, req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error) {
	resp, err := rt.Publish(context.Background(), req)
	if err != nil {
		return nil, err
	}
	auth, err := rt.AuthorizeHost(context.Background(), bindReq(req))
	if err != nil {
		return nil, err
	}
	resp.Connection.Credential = auth.GetCredential()
	return resp, nil
}

// publish is publishBound, unpublished when the test ends (before the
// volume is deleted).
func publish(t testing.TB, rt *Runtime, req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error) {
	t.Helper()
	t.Cleanup(func() { _ = unpublish(rt, req.GetAttachmentId(), req.GetVolumeId()) })
	return publishBound(rt, req)
}

// openAs opens volume id's image read-write with credential.
func openAs(t testing.TB, credential, id string) (*rbd.Image, error) {
	t.Helper()
	conn, err := cephtest.Shared(t).ConnectWith(credential)
	if err != nil {
		return nil, err
	}
	t.Cleanup(conn.Shutdown)
	return openImage(t, conn, id)
}

// openImage opens volume id's image read-write over conn.
func openImage(t testing.TB, conn *rados.Conn, id string) (*rbd.Image, error) {
	ioctx, err := conn.OpenIOContext(cephtest.Shared(t).Pool)
	if err != nil {
		return nil, err
	}
	t.Cleanup(ioctx.Destroy)
	ioctx.SetNamespace(id)
	return rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
}

func TestPublish(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	req := publishReq(id, 11, active)
	att := req.GetAttachmentId()
	resp, err := publish(t, rt, req)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := rbdconn.Parse(resp.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	if conn.Pool != c.Pool || conn.Namespace != id || conn.Image != "disk" || conn.FSID != c.FSID || conn.MonHost == "" {
		t.Fatalf("connection %s, fsid %s, mon_host %q; want pool %s, namespace %s, image disk, fsid %s and a mon_host", conn.Handle(), conn.FSID, conn.MonHost, c.Pool, id, c.FSID)
	}
	if !c.UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("AuthorizeHost created no cephx user")
	}
	img, err := openAs(t, string(conn.Credential()), id)
	if err != nil {
		t.Fatalf("the attachment's user can't open its volume: %v", err)
	}
	_ = img.Close()

	again, err := publishBound(rt, req)
	if err != nil || !proto.Equal(again, resp) {
		t.Fatalf("repeated Publish = %v, %v; want the first answer", again, err)
	}
	changed := proto.CloneOf(req)
	changed.ReadOnly = true
	_, err = rt.Publish(t.Context(), changed)
	expectReason(t, err, eristatus.ReasonConflict, "Publish with another read_only")

	_, err = rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
	expectReason(t, err, eristatus.ReasonInUse, "DeleteVolume of a published volume")

	for range 2 {
		if err := unpublish(rt, att, id); err != nil {
			t.Fatalf("Unpublish (idempotent): %v", err)
		}
	}
	if c.UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("Unpublish left the cephx user")
	}
	_, err = rt.Publish(t.Context(), req)
	expectReason(t, err, eristatus.ReasonConflict, "re-Publish of a released attachment")
}

func TestPublishRefusals(t *testing.T) {
	rt := newRuntime(t)
	_, err := rt.Publish(t.Context(), publishReq(newVolumeID(t), 11, active))
	expectCode(t, err, codes.NotFound, "Publish of an unknown volume")
	id := newReadyVolume(t, rt)
	_, err = rt.Publish(t.Context(), publishReq(id, 11, corev1alpha1.GrantMode_GRANT_MODE_UNSPECIFIED))
	expectCode(t, err, codes.InvalidArgument, "Publish without a grant mode")
	_, err = rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: attachmentOf(id, 11)})
	expectCode(t, err, codes.InvalidArgument, "Unpublish without a volume_id")
	unknown := newVolumeID(t)
	expectCode(t, unpublish(rt, attachmentOf(unknown, 11), unknown), codes.NotFound, "a cell's Unpublish on an unknown volume")
	if _, err := rt.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "base-" + unknown, VolumeId: unknown}); err != nil {
		t.Fatalf("central's Unpublish on an unknown volume: %v", err)
	}
}

// TestDelegateBeforeReady: a volume has a cell, and so a Publish, only once it is READY.
func TestDelegateBeforeReady(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/publish", ocidisktest.Pattern(1<<20, 31), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	rt := newRuntime(t)
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	holdBlobs(t)
	req := createReq(id, 16<<20, ociSourceOf(f.Reference))
	if _, err := rt.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	waitHeld(t)
	_, err = rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: id, Delegation: delegationOf(id)})
	expectCode(t, err, codes.FailedPrecondition, "Delegate of a PROVISIONING volume")
	_, err = rt.Publish(t.Context(), publishReq(id, 11, active))
	expectReason(t, err, eristatus.ReasonNotDelegated, "Publish of a PROVISIONING volume")
	registry.ReleaseBlobs()
	settle(t, rt, req)
	giveCell(t, rt, id)
	if _, err := publish(t, rt, publishReq(id, 11, active)); err != nil {
		t.Fatalf("Publish once READY: %v", err)
	}
}

func TestPromote(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	if _, err := publish(t, rt, publishReq(id, 11, active)); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(t, rt, publishReq(id, 12, target)); err != nil {
		t.Fatalf("Publish of a migration target: %v", err)
	}
	promote := func(req *volumeruntimev1alpha1.PromoteRequest) error {
		_, err := rt.Promote(t.Context(), req)
		return err
	}
	expectReason(t, promote(promoteReq(id, 12)), eristatus.ReasonReleaseRequired, "Promote beside the source")
	if err := unpublish(rt, attachmentOf(id, 11), id); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := promote(promoteReq(id, 12)); err != nil {
			t.Fatalf("Promote (idempotent): %v", err)
		}
	}
	_, err := rt.Publish(t.Context(), publishReq(id, 11, active))
	expectReason(t, err, eristatus.ReasonStaleEpoch, "the released source's re-Publish")
	other := promoteReq(id, 12)
	other.Epoch = 13
	expectCode(t, promote(other), codes.InvalidArgument, "Promote at another epoch than published")
	expectCode(t, promote(promoteReq(id, 13)), codes.NotFound, "Promote of an unknown attachment")
}

func TestPublishOnAnotherVolumeIsConflict(t *testing.T) {
	rt := newRuntime(t)
	one, two, d := twoOfOneBase(t, rt)
	pub := cellPublish(one, d, 11)
	att := pub.GetAttachmentId()
	if _, err := publish(t, rt, pub); err != nil {
		t.Fatal(err)
	}
	_, err := publish(t, rt, cellPublish(two, d, 11))
	expectReason(t, err, eristatus.ReasonConflict, "authorizing one attachment on two volumes")
	// Neither the refusal nor the Unpublish of volume two touches volume
	// one's user; volume two goes on with another attachment.
	if err := unpublish(rt, att, two); err != nil {
		t.Fatal(err)
	}
	if !cephtest.Shared(t).UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("volume two's refusal or Unpublish deleted volume one's user")
	}
	if _, err := publish(t, rt, cellPublish(two, d, 12)); err != nil {
		t.Fatalf("another attachment on volume two: %v", err)
	}
}

func TestDeleteVolumeRemovesLeftoverUsers(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	giveCell(t, rt, id)
	att := attachmentOf(id, 11)
	if _, err := publishBound(rt, publishReq(id, 11, active)); err != nil {
		t.Fatal(err)
	}
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}
	if err := takeBack(rt, id); err != nil {
		t.Fatal(err)
	}
	// A user that outlived its Unpublish, e.g. a failed auth rm.
	c.NewUser(t, rbdconn.User(att, 1), id)
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatal(err)
	}
	if c.UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("DeleteVolume left an attachment's user")
	}
}

// An attachment's user belongs to the volume its caps name: a volume that
// released the attachment before it was published elsewhere must not
// delete the user, neither on a repeated Unpublish nor on DeleteVolume.
func TestReleasedAttachmentKeepsAnotherVolumesUser(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	one, two, d := twoOfOneBase(t, rt)
	pub := cellPublish(one, d, 11)
	att := pub.GetAttachmentId()
	if _, err := publish(t, rt, pub); err != nil {
		t.Fatal(err)
	}
	if err := unpublish(rt, att, one); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(t, rt, cellPublish(two, d, 11)); err != nil {
		t.Fatalf("Publish on volume two after its release on volume one: %v", err)
	}
	if err := unpublish(rt, att, one); err != nil {
		t.Fatal(err)
	}
	if !c.UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("a repeated Unpublish on volume one deleted the user of volume two's attachment")
	}
	if _, err := rt.Unpublish(t.Context(), baseRelease(one, d)); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: one}); err != nil {
		t.Fatal(err)
	}
	if !c.UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("DeleteVolume of volume one deleted the user of volume two's attachment")
	}
}

// TestAFailedAuthorizeLeaksNoUser: an AuthorizeHost that dies after it made
// the attachment's user leaves the user's serial in the record, so
// DeleteVolume revokes the user.
func TestAFailedAuthorizeLeaksNoUser(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	giveCell(t, rt, id)
	att := attachmentOf(id, 11)
	t.Cleanup(func() { _ = c.RemoveUser(rbdconn.User(att, 1)) })
	reset := faults.Set("rbdruntime.authorize.created", func() error { return errors.New("crash") })
	defer reset()
	if _, err := publishBound(rt, publishReq(id, 11, active)); err == nil {
		t.Fatal("the AuthorizeHost succeeded despite its failure")
	}
	if !c.UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("the failed AuthorizeHost made no user: the test failed it too early")
	}
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err == nil {
		t.Fatal("DeleteVolume of a published volume succeeded")
	}
	if err := unpublish(rt, att, id); err != nil {
		t.Fatal(err)
	}
	if c.UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("the failed AuthorizeHost's user outlived its Unpublish")
	}
	if err := takeBack(rt, id); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatal(err)
	}
}
