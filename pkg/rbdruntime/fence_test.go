// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/netip"
	"slices"
	"strings"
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
	img, err := openAs(t, string(conn.Credential()), id)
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
	ws, err := rt.cluster.watchers(ioctx.IOContext)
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
	expectNoAccess(t, att)
	if ip, err := addrIP(ws[0].Addr); err != nil || ip != conn.Address || !blockedNow(t, ip) {
		t.Fatalf("the fenced holder's watcher %s, of address %s, is not blocklisted (%v)", ws[0].Addr, conn.Address, blocklisted(t))
	}
	if left, _ := rt.cluster.watchers(ioctx.IOContext); len(left) != 0 {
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
	expectReason(t, err, eristatus.ReasonFenced, "Publish at the fenced epoch after Unfence")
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

// TestFenceBreaksTheFencedOwnersLock: a fenced holder that owned the
// image's exclusive lock loses it at once, so the next holder need not
// wait for its watch to time out, nor break the lock itself, which its key
// may not do with a blocklist.
func TestFenceBreaksTheFencedOwnersLock(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	_, key := publishKey(t, rt, id, 1)
	img, err := openAs(t, key, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	if _, err := img.WriteAt(bytes.Repeat([]byte{1}, 4096), 0); err != nil {
		t.Fatal(err)
	}
	header := "rbd_header." + imageIDOf(t, id)
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	if info, err := ioctx.ListLockers(header, imageLock); err != nil || len(info.Clients) != 1 {
		t.Fatalf("the image's lockers before the fence: %+v, %v; want the holder", info, err)
	}
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	if info, err := ioctx.ListLockers(header, imageLock); err != nil || len(info.Clients) != 0 {
		t.Fatalf("the image's lockers after the fence: %+v, %v; want none", info, err)
	}
}

// splitCredential takes a credential, <user>:<key>:<address>, apart.
func splitCredential(t testing.TB, credential string) (user, key string, address netip.Addr) {
	p := strings.SplitN(credential, ":", 3)
	if len(p) == 3 {
		address, _ = netip.ParseAddr(p[2])
	}
	if !address.IsValid() {
		t.Fatal("the credential is not <user>:<key>:<address>")
	}
	return p[0], p[1], address
}

// secretOf is the key of a credential.
func secretOf(credential string) string {
	_, key, _ := splitCredential(nil, credential)
	return key
}

// publishKey publishes a new active attachment of volume id at epoch and
// returns it with the credential testHost is authorized with.
func publishKey(t testing.TB, rt *Runtime, id string, epoch int64) (att, key string) {
	t.Helper()
	att = newAttachmentID()
	resp, err := publish(t, rt, publishReq(att, id, epoch, active))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := rbdconn.Parse(resp.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	return att, string(conn.Credential())
}

// TestUnfenceBringsNoHolderBack: Unfence lowers no watermark. The fenced
// holder stays fenced, and its credential dead; the next epoch gets another
// credential, which works.
func TestUnfenceBringsNoHolderBack(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	att, old := publishKey(t, rt, id, 1)
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: id}); err != nil {
		t.Fatal(err)
	}
	_, err := publishBound(rt, publishReq(att, id, 1, active))
	expectReason(t, err, eristatus.ReasonFenced, "the fenced holder's repeated Publish after Unfence")
	if img, err := openAs(t, old, id); err == nil {
		_ = img.Close()
		t.Fatal("the fenced credential opens the image after Unfence")
	}
	resp, err := publish(t, rt, publishReq(newAttachmentID(), id, 2, active))
	if err != nil {
		t.Fatalf("the Publish of the next epoch: %v", err)
	}
	c, err := rbdconn.Parse(resp.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	if c.Key == secretOf(old) || strings.HasPrefix(old, c.User+":") {
		t.Fatal("the fenced credential, or its user, came back")
	}
	img, err := openAs(t, string(c.Credential()), id)
	if err != nil {
		t.Fatalf("the new key does not open the image: %v", err)
	}
	_ = img.Close()
}

// blocklistedRanges returns the ranges on the OSD blocklist, as Ceph
// prints them (ip:0/bits).
func blocklistedRanges(t testing.TB) []string {
	t.Helper()
	out, info, err := cephtest.Shared(t).Admin(t).MonCommand([]byte(`{"prefix":"osd blocklist ls","format":"json"}`))
	if err != nil {
		t.Fatalf("osd blocklist ls: %v (%s)", err, info)
	}
	// Ceph 20 prints two JSON arrays: the addresses, then the ranges.
	dec := json.NewDecoder(bytes.NewReader(out))
	var addrs []json.RawMessage
	if err := dec.Decode(&addrs); err != nil {
		t.Fatal(err)
	}
	var entries []struct {
		Range string `json:"range"`
	}
	if err := dec.Decode(&entries); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	var ranges []string
	for _, e := range entries {
		ranges = append(ranges, e.Range)
	}
	return ranges
}

// releaseLater releases, when the test ends, every fence obligation of
// volume id, which removes the entries no other obligation needs.
func releaseLater(t testing.TB, _ *Runtime, id string) {
	t.Helper()
	cfg := testConfig(t)
	t.Cleanup(func() { releaseWhere(t, cfg, func(o FenceObligation) bool { return o.Volume == id }) })
}

// releaseWhere releases the fence obligations that match, as an operator
// would after fencing their hosts physically.
func releaseWhere(t testing.TB, cfg Config, match func(FenceObligation) bool) {
	t.Helper()
	a, err := NewAdmin(cfg)
	if err != nil {
		t.Error(err)
		return
	}
	defer a.Close()
	obs, seq, err := a.FenceObligations(context.Background())
	if err != nil {
		t.Error(err)
		return
	}
	var ids []string
	for _, o := range obs {
		if match(o) {
			ids = append(ids, o.ID)
		}
	}
	if len(ids) == 0 {
		return
	}
	if _, err := a.ReleaseFence(context.Background(), FenceRelease{Obligations: ids, AsOf: seq, Evidence: EvidencePhysicallyFenced, Note: "test cleanup"}); err != nil {
		t.Errorf("releasing %v: %v", ids, err)
	}
}
