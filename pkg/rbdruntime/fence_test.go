// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"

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
	if c.UserExists(t, rbdconn.User(att, 1)) {
		t.Fatal("the fenced holder's user still exists")
	}
	if !slices.Contains(blocklisted(t), ws[0].Addr) {
		t.Fatalf("the fenced holder's watcher %s is not blocklisted (%v)", ws[0].Addr, blocklisted(t))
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

// TestFenceBlocklistsAWatcherWithoutASession: a client that lost its
// monitor session (here: killed, its watch lingering) cannot be attributed
// to a live holder, and Fence blocklists its watch too.
func TestFenceBlocklistsAWatcherWithoutASession(t *testing.T) {
	c := cephtest.Shared(t)
	cfg := testConfig(t)
	cfg.FenceSessionGrace = time.Second
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	att, key := publishKey(t, rt, id, 1)
	dir := t.TempDir()
	keyring, conf := filepath.Join(dir, "keyring"), filepath.Join(dir, "ceph.conf")
	if err := os.WriteFile(keyring, []byte(fmt.Sprintf("[client.%s]\n\tkey = %s\n", rbdconn.User(att, 1), secretOf(key))), 0o600); err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf("[global]\nfsid = %s\nmon_host = %s\nkeyring = %s\n", c.FSID, c.MonHost, keyring)
	if err := os.WriteFile(conf, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	src := fmt.Sprintf(`json:{"driver":"raw","file":{"driver":"rbd","pool":%q,"namespace":%q,"image":%q,"user":%q,"conf":%q}}`,
		c.Pool, id, ImageName, rbdconn.User(att, 1), conf)
	qemuIO := exec.Command("qemu-io", "-c", "sleep 600000", src)
	qemuIO.Env = []string{"PATH=" + os.Getenv("PATH")}
	if err := qemuIO.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = qemuIO.Process.Kill(); _ = qemuIO.Wait() })
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	waitWatchers(t, rt, ioctx.IOContext, 1)
	_ = qemuIO.Process.Kill()
	_ = qemuIO.Wait()
	// Its session closes with the process; its watch lingers.
	if ws, _ := rt.cluster.watchers(ioctx.IOContext); len(ws) != 1 {
		t.Fatalf("the killed client's watch is gone already (%v)", ws)
	}
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	if ws, err := rt.cluster.watchers(ioctx.IOContext); err != nil || len(ws) != 0 {
		t.Fatalf("watchers after the fence: %v, %v; want none", ws, err)
	}
}

// waitWatchers waits until the image in ioctx's namespace has n watchers.
func waitWatchers(t testing.TB, rt *Runtime, ioctx *rados.IOContext, n int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ws, err := rt.cluster.watchers(ioctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(ws) == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the image has watchers %v, want %d", ws, n)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// secretOf is the key of a credential.
func secretOf(credential string) string {
	_, key, _ := strings.Cut(credential, ":")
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

// TestFenceBlocklistsHostsButNotItsOwn: with FenceBlocklistsHosts, Fence
// blocklists a fenced client's whole IP, except the provider's own: every
// test client shares the provider's 127.0.0.1, so none is, and the
// provider still works.
func TestFenceBlocklistsHostsButNotItsOwn(t *testing.T) {
	cfg := testConfig(t)
	cfg.FenceBlocklistsHosts = true
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	_, conn := tenant(t, rt, id)
	w := newWriter(t, conn, id)
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	w.expectCutOff(t, "Fence")
	for _, a := range blocklisted(t) {
		if strings.HasSuffix(a, ":0/0") {
			t.Fatalf("Fence blocklisted the provider's own host: %s", a)
		}
	}
	newReadyVolume(t, rt)
}

// TestHostEntry: a fenced client's host is blocklisted whole unless its IP
// is protected: the provider host's or a Ceph daemon's (an OSD's, say, on
// a host that runs both).
func TestHostEntry(t *testing.T) {
	protected := []netip.Addr{netip.MustParseAddr("10.0.0.1"), netip.MustParseAddr("10.0.0.50"), netip.MustParseAddr("fd00::50")}
	for _, c := range []struct {
		addr, want string
		ok         bool
	}{
		{"10.0.0.7:0/1234", "10.0.0.7:0/0", true},
		{"10.0.0.1:0/1234", "", false},
		{"10.0.0.50:0/1234", "", false},
		{"[fd00::50]:0/1234", "", false},
		{"[fd00::7]:0/1234", "[fd00::7]:0/0", true},
		{"garbage", "", false},
		{bareAddr("v1:10.0.0.7:0/1"), "10.0.0.7:0/0", true},
	} {
		got, ok := hostEntry(c.addr, protected)
		if got != c.want || ok != c.ok {
			t.Errorf("hostEntry(%q) = %q, %v; want %q, %v", c.addr, got, ok, c.want, c.ok)
		}
	}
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

// TestFenceSparesALiveHolderBetweenMonitors: a live holder hunting for a
// monitor (a failover) has no monitor session for a moment, and Fence,
// seeing only its watch, blocklisted it as it would a dead client. Fence
// judges a session-less watcher again after FenceSessionGrace: the
// unfenced holder of the next epoch, whose session the monitors hide from
// the first reads (as during its hunt), keeps writing.
func TestFenceSparesALiveHolderBetweenMonitors(t *testing.T) {
	cfg := testConfig(t)
	cfg.FenceSessionGrace = time.Second
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	publishKey(t, rt, id, 1)
	// The next epoch's holder is authorized once this one is fenced; core may
	// repeat the Fence.
	fence(t, rt, id, "Manual")
	live, key := newAttachmentID(), ""
	resp, err := publish(t, rt, publishReq(live, id, 2, active))
	if err != nil {
		t.Fatal(err)
	}
	if c, err := rbdconn.Parse(resp.GetConnection()); err != nil {
		t.Fatal(err)
	} else {
		key = string(c.Credential())
	}
	img, err := openAs(t, key, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	if _, err := img.WriteAt([]byte("target"), 0); err != nil {
		t.Fatal(err)
	}
	// The target's session is hidden from the Fence's first read of them, and
	// shown from the second on (after the grace).
	reads := 0
	entity := "client." + rbdconn.User(live, 1)
	rt.cluster.monSessionsHook = func(_ string, ss []monSession) []monSession {
		if reads++; reads > 1 {
			return ss
		}
		return slices.DeleteFunc(ss, func(s monSession) bool { return s.Entity == entity })
	}
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if _, err := img.WriteAt([]byte("target"), 0); err != nil {
			t.Fatalf("the unfenced target's write %d after the fence: %v", i, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if reads < 2 {
		t.Fatalf("Fence read the sessions %d times; the test hides the target from the first", reads)
	}
}
