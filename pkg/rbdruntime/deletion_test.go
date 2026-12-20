// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

func deleteVolume(rt *Runtime, id string) error {
	_, err := rt.DeleteVolume(context.Background(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
	return err
}

// restrictionOf returns the volume restriction of vol by incident.
func restrictionOf(t testing.TB, rt *Runtime, vol, incident string) VolumeRestriction {
	t.Helper()
	rs, err := rt.VolumeRestrictions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(rs, func(r VolumeRestriction) bool { return r.Volume == vol && r.Incident == incident })
	if i < 0 {
		t.Fatalf("no restriction of %s by %s in %+v", vol, incident, rs)
	}
	return rs[i]
}

// expectRestricted checks whether vol is restricted (by incident), by
// VolumeIntegrity.
func expectRestricted(t testing.TB, rt *Runtime, vol, incident string, want bool, when string) {
	t.Helper()
	vi, err := rt.VolumeIntegrity(t.Context(), vol)
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Contains(vi.Incidents, incident); got != want {
		t.Fatalf("%s: %s restricted by %s: %v (%+v), want %v", when, vol, incident, got, vi, want)
	}
}

// obligationIDsOf returns the ids of volume id's standing obligations.
func obligationIDsOf(t testing.TB, rt *Runtime, id string) []string {
	var ids []string
	for _, o := range obligationsOf(t, rt, id) {
		ids = append(ids, o.ID)
	}
	slices.Sort(ids)
	return ids
}

// adminNamespace returns an admin I/O context on namespace ns of the test
// pool.
func adminNamespace(t testing.TB, ns string) *rados.IOContext {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ioctx.Destroy)
	ioctx.SetNamespace(ns)
	return ioctx
}

// TestRetireOnVerifiedDeletion: a restricted volume deleted for good has
// its restriction retired with the disposition Deleted, its image id and
// the backend check, at once. The incident's fence part stays open (the
// pool's FenceIntegrityHealthy False until acknowledged), every fence
// obligation of the volume stays, a resolution of it is refused. A volume
// made again with the same id does not inherit the restriction.
func TestRetireOnVerifiedDeletion(t *testing.T) {
	rt := newRuntime(t)
	ackOpenLater(t, rt)
	v := newReadyVolume(t, rt)
	releaseLater(t, rt, v)
	img := imageIDOf(t, v)
	in := removedEntryIncident(t, rt, v, "192.0.2.110")
	obligations := obligationIDsOf(t, rt, v)

	if err := deleteVolume(rt, v); err != nil {
		t.Fatal(err)
	}
	r := restrictionOf(t, rt, v, in.ID)
	if r.Resolved != nil || r.Deleted == nil || !slices.Equal(r.Deleted.ImageIDs, []string{img}) || r.Deleted.At.IsZero() ||
		!strings.Contains(r.Deleted.Check, "lists no object") || !strings.Contains(r.Deleted.Check, "namespace "+v) {
		t.Fatalf("the restriction after the deletion: %+v (%+v), want Deleted with image %s and the check", r, r.Deleted, img)
	}
	fi, err := rt.FenceIntegrity(t.Context())
	if err != nil || fi.Healthy || !slices.ContainsFunc(fi.Open, func(i FenceIncident) bool { return i.ID == in.ID && !i.Acknowledged }) {
		t.Fatalf("FenceIntegrity after the retirement: %+v, %v; want the incident's fence part still open", fi, err)
	}
	if got := obligationIDsOf(t, rt, v); !slices.Equal(got, obligations) {
		t.Fatalf("the obligations after the retirement: %v, were %v", got, obligations)
	}
	acknowledge(t, rt, in.ID)
	if _, err := rt.ResolveVolumeIntegrity(t.Context(), VolumeResolve{Incident: in.ID, Volumes: []string{v}, By: "ops", Note: "n"}); !errors.Is(err, errResolve) {
		t.Fatalf("a resolution of the retired volume: %v, want it refused", err)
	}

	// Made again: a new image, not restricted.
	if _, err := rt.CreateVolume(t.Context(), createReq(v, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(t, rt, publishReq(newAttachmentID(), v, 2, active)); err != nil {
		t.Fatalf("a Publish of the volume made again: %v", err)
	}
}

// TestRetireRefusedUntilVerified: a deletion cut short (purge budget
// spent), an object of the image left in its namespace, or an image left
// in the namespace's RBD trash: the restriction is not retired, by the
// delete nor by an audit. It is retired once the namespace is verified
// empty.
func TestRetireRefusedUntilVerified(t *testing.T) {
	cfg := testConfig(t)
	cfg.PurgeBudget = 1
	short := newRuntimeWith(t, cfg)
	rt := newRuntime(t)
	ackOpenLater(t, rt)
	v := newReadyVolume(t, rt)
	releaseLater(t, rt, v)
	img := imageIDOf(t, v)
	in := removedEntryIncident(t, rt, v, "192.0.2.111")
	acknowledge(t, rt, in.ID)

	// Cut short: Unavailable, the image's objects stay.
	if err := deleteVolume(short, v); err == nil {
		t.Fatal("the delete with no purge budget finished")
	}
	auditFor(t, rt, "")
	expectRestricted(t, rt, v, in.ID, true, "after a delete cut short and an audit")

	// Finished, but the retirement crashed: a stray object of the image
	// is left, then a trash entry.
	rt.beforeRetire = func(bool, string) (bool, string, error) { return false, "", errors.New("crash") }
	if err := deleteVolume(rt, v); err != nil {
		t.Fatal(err)
	}
	rt.beforeRetire = nil
	stray := "rbd_data." + img + ".0000000000000000"
	io := adminNamespace(t, v)
	if err := io.WriteFull(stray, []byte("left")); err != nil {
		t.Fatal(err)
	}
	auditFor(t, rt, "")
	expectRestricted(t, rt, v, in.ID, true, "with an object of the image left")
	if err := io.Delete(stray); err != nil {
		t.Fatal(err)
	}

	root := adminNamespace(t, "")
	if err := rbd.NamespaceCreate(root, v); err != nil {
		t.Fatal(err)
	}
	if err := rbd.CreateImage(io, "trashed", 1<<20, rbd.NewRbdImageOptions()); err != nil {
		t.Fatal(err)
	}
	trashed, err := rbd.OpenImage(io, "trashed", rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err := trashed.Trash(0); err != nil {
		t.Fatal(err)
	}
	_ = trashed.Close()
	auditFor(t, rt, "")
	expectRestricted(t, rt, v, in.ID, true, "with an image in the namespace's trash")
	infos, err := rbd.GetTrashList(io)
	if err != nil || len(infos) != 1 {
		t.Fatalf("the trash: %+v, %v", infos, err)
	}
	if err := rbd.TrashRemove(io, infos[0].Id, true); err != nil {
		t.Fatal(err)
	}
	if err := rbd.NamespaceRemove(root, v); err != nil {
		t.Fatal(err)
	}
	auditFor(t, rt, "")
	expectRestricted(t, rt, v, in.ID, false, "once the namespace is verified empty")
	if r := restrictionOf(t, rt, v, in.ID); r.Deleted == nil || !slices.Equal(r.Deleted.ImageIDs, []string{img}) {
		t.Fatalf("the retirement %+v", r.Deleted)
	}
}

// TestRetireAfterACrash: the retirement crashed after the deletion
// finished. A repeated DeleteVolume retires it; so does the audit of a
// restarted provider.
func TestRetireAfterACrash(t *testing.T) {
	for _, by := range []string{"a repeated DeleteVolume", "a restarted provider's audit"} {
		t.Run(by, func(t *testing.T) {
			rt := newRuntime(t)
			ackOpenLater(t, rt)
			v := newReadyVolume(t, rt)
			releaseLater(t, rt, v)
			in := removedEntryIncident(t, rt, v, "192.0.2.112")
			acknowledge(t, rt, in.ID)
			rt.beforeRetire = func(bool, string) (bool, string, error) { return false, "", errors.New("crash") }
			if err := deleteVolume(rt, v); err != nil {
				t.Fatal(err)
			}
			rt.beforeRetire = nil
			expectRestricted(t, rt, v, in.ID, true, "after the crash")
			if by == "a repeated DeleteVolume" {
				if err := deleteVolume(rt, v); err != nil {
					t.Fatal(err)
				}
			} else {
				rt = newRuntime(t)
				auditFor(t, rt, "")
			}
			expectRestricted(t, rt, v, in.ID, false, "after "+by)
		})
	}
}

// TestConcurrentDeletesRetireOnce: deletes racing each other retire the
// restriction once, with one disposition.
func TestConcurrentDeletesRetireOnce(t *testing.T) {
	rt, other := newRuntime(t), newRuntime(t)
	ackOpenLater(t, rt)
	v := newReadyVolume(t, rt)
	releaseLater(t, rt, v)
	in := removedEntryIncident(t, rt, v, "192.0.2.113")
	acknowledge(t, rt, in.ID)
	var wg sync.WaitGroup
	for _, r := range []*Runtime{rt, other, rt, other} {
		wg.Go(func() { _ = deleteVolume(r, v) })
	}
	wg.Wait()
	if err := deleteVolume(rt, v); err != nil {
		t.Fatal(err)
	}
	expectRestricted(t, rt, v, in.ID, false, "after the racing deletes")
	ins, err := rt.FenceIncidents(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(ins, func(i FenceIncident) bool { return i.ID == in.ID })
	if i < 0 || len(ins[i].Deleted) != 1 || ins[i].Deleted[0].Volume != v {
		t.Fatalf("the incident %+v, want one Deleted disposition of %s", ins[i], v)
	}
}

// TestRecreatedVolumeKeepsALaterRestriction: the retirement of a deleted
// volume is still pending (crashed) when a volume of the same id is made
// again and an incident about it opens. The audit retires the earlier
// incident (the deleted image is verified gone by its id) and keeps the
// later one, which may concern the new image: new access stays refused.
func TestRecreatedVolumeKeepsALaterRestriction(t *testing.T) {
	rt := newRuntime(t)
	ackOpenLater(t, rt)
	v := newReadyVolume(t, rt)
	releaseLater(t, rt, v)
	first := removedEntryIncident(t, rt, v, "192.0.2.114")
	acknowledge(t, rt, first.ID)
	rt.beforeRetire = func(bool, string) (bool, string, error) { return false, "", errors.New("crash") }
	if err := deleteVolume(rt, v); err != nil {
		t.Fatal(err)
	}
	rt.beforeRetire = nil
	if _, err := rt.CreateVolume(t.Context(), createReq(v, 16<<20, nil)); err != nil {
		t.Fatal(err)
	}
	later := removedEntryIncident(t, rt, v, "192.0.2.115")
	acknowledge(t, rt, later.ID)
	auditFor(t, rt, "")
	expectRestricted(t, rt, v, first.ID, false, "the earlier incident")
	expectRestricted(t, rt, v, later.ID, true, "the incident opened after the volume was made again")
	_, err := publish(t, rt, publishReq(newAttachmentID(), v, 2, active))
	expectVolumeRefused(t, err, "a Publish of the volume made again, restricted by the later incident")
	resolveVolume(t, rt, later.ID, v)
}
