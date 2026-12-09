// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/ectobase/ectobase/eri/eristatus"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// blocklisted returns the addresses on the OSD blocklist.
func blocklisted(t testing.TB) []string {
	t.Helper()
	out, info, err := cephtest.Shared(t).Admin(t).MonCommand([]byte(`{"prefix":"osd blocklist ls","format":"json"}`))
	if err != nil {
		t.Fatalf("osd blocklist ls: %v (%s)", err, info)
	}
	// Ceph 20 prints two JSON arrays: the addresses, then the ranges.
	var entries []struct {
		Addr string `json:"addr"`
	}
	if err := json.NewDecoder(bytes.NewReader(out)).Decode(&entries); err != nil {
		t.Fatal(err)
	}
	var addrs []string
	for _, e := range entries {
		addrs = append(addrs, e.Addr)
	}
	return addrs
}

func TestFence(t *testing.T) {
	c := cephtest.Shared(t)
	rt := newRuntime(t)
	id, att := newReadyVolume(t, rt), newAttachmentID()
	resp, err := publish(t, rt, publishReq(att, id, 1, active))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := rbdconn.Parse(resp.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	// The holder's client: it has the image open, so it watches it.
	img, err := openAs(t, att, conn.Key, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	data := bytes.Repeat([]byte{0x5a}, 4096)
	if _, err := img.WriteAt(data, 0); err != nil {
		t.Fatalf("the holder's write before the fence: %v", err)
	}
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ws, err := rt.cluster.watchers(ioctx)
	if err != nil || len(ws) != 1 {
		t.Fatalf("watchers before the fence = %v, %v; want the holder's one", ws, err)
	}

	fence := func(upTo int64) error {
		_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: upTo, Reason: "test"})
		return err
	}
	for range 2 {
		if err := fence(1); err != nil {
			t.Fatalf("Fence(1) (idempotent): %v", err)
		}
	}
	if c.UserExists(t, rbdconn.User(att)) {
		t.Fatal("the fenced holder's user still exists")
	}
	if !slices.Contains(blocklisted(t), ws[0].Addr) {
		t.Fatalf("the fenced holder's watcher %s is not blocklisted (%v)", ws[0].Addr, blocklisted(t))
	}
	if left, _ := rt.cluster.watchers(ioctx); len(left) != 0 {
		t.Fatalf("the fenced holder still watches the image: %v", left)
	}
	if _, err := img.WriteAt(data, 4096); err == nil {
		t.Fatal("the fenced holder's write succeeded")
	}

	_, err = rt.Publish(t.Context(), publishReq(att, id, 1, active))
	expectReason(t, err, eristatus.ReasonFenced, "the fenced holder's re-Publish")
	if _, err := publish(t, rt, publishReq(newAttachmentID(), id, 2, active)); err != nil {
		t.Fatalf("Publish above the watermark: %v", err)
	}
	if _, err := rt.Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id}); err != nil {
		t.Fatal(err)
	}
	_, err = rt.Publish(t.Context(), publishReq(newAttachmentID(), id, 1, active))
	expectReason(t, err, eristatus.ReasonStaleEpoch, "Publish below the active epoch after Unfence")
}

func TestFenceRefusals(t *testing.T) {
	rt := newRuntime(t)
	_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: newVolumeID(t), UpToEpoch: 1})
	expectCode(t, err, codes.NotFound, "Fence of an unknown volume")
	if _, err := rt.Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: newVolumeID(t)}); err != nil {
		t.Fatalf("Unfence of an unknown volume: %v", err)
	}
	id := newReadyVolume(t, rt)
	_, err = rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 0})
	expectCode(t, err, codes.InvalidArgument, "Fence(0)")
}

func TestIdentity(t *testing.T) {
	rt := newRuntime(t)
	s := rt.identity()
	info, err := s.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	caps := info.GetCapabilities()
	if caps["eri.ectobase.dev/volume-drivers"] != "ceph-rbd" || caps["eri.ectobase.dev/volume-sources"] != "oci-disk" {
		t.Fatalf("capabilities %v", caps)
	}
	if !slices.Equal(info.GetServices(), []string{volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName}) {
		t.Fatalf("services %v", info.GetServices())
	}
	if p, err := s.Probe(t.Context(), &identityv1alpha1.ProbeRequest{}); err != nil || !p.GetReady() {
		t.Fatalf("Probe = %v, %v; want ready", p, err)
	}
}
