// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

func TestHostRanges(t *testing.T) {
	g := hostGuard{protected: []netip.Addr{netip.MustParseAddr("10.0.0.1"), netip.MustParseAddr("fd00::1")}}
	ranges, refused := hostRanges([]string{
		"10.0.0.7", "10.0.0.7", // twice: one range
		"10.0.0.9/32", // a /32 is the plain IP
		"fd00::7",
		"2001:db8::10/128",
		"::ffff:10.0.0.8",     // IPv4-mapped: as IPv4
		"::ffff:10.0.0.7/128", // likewise, and a duplicate
		"10.0.0.1",            // the provider's or a monitor's own
		"10.0.0.1/32",
		"10.0.1.0/24", // wider than one address
		"127.0.0.4/30",
		"2001:db8::/64",
		"0.0.0.0/0",
		"::/0",
		"0.0.0.0", // unspecified
		"::",
		"224.0.0.1", // multicast
		"fe80::1%eth0",
		"not-an-address",
		"10.0.0.9/33",
	}, g)
	want := []string{"10.0.0.7/32", "10.0.0.9/32", "fd00::7/128", "2001:db8::10/128", "10.0.0.8/32"}
	if !slices.Equal(ranges, want) {
		t.Errorf("ranges = %v, want %v", ranges, want)
	}
	wantRefused := []string{"10.0.0.1", "10.0.0.1/32", "10.0.1.0/24", "127.0.0.4/30", "2001:db8::/64", "0.0.0.0/0", "::/0",
		"0.0.0.0", "::", "224.0.0.1", "fe80::1%eth0", "not-an-address", "10.0.0.9/33"}
	if got := refusedAddrs(t, refused); !slices.Equal(got, wantRefused) {
		t.Errorf("refused = %v, want %v", got, wantRefused)
	}
}

// TestHostRangesWithinTheStorageCIDRs: with storage CIDRs, an address
// outside every one is refused.
func TestHostRangesWithinTheStorageCIDRs(t *testing.T) {
	g := hostGuard{storage: []netip.Prefix{netip.MustParsePrefix("10.20.0.0/16"), netip.MustParsePrefix("fd20::/64")}}
	ranges, refused := hostRanges([]string{"10.20.3.4", "10.21.0.1", "fd20::5", "fd21::5", "192.0.2.1", "::ffff:10.20.9.9"}, g)
	if want := []string{"10.20.3.4/32", "fd20::5/128", "10.20.9.9/32"}; !slices.Equal(ranges, want) {
		t.Errorf("ranges = %v, want %v", ranges, want)
	}
	if got, want := refusedAddrs(t, refused), []string{"10.21.0.1", "fd21::5", "192.0.2.1"}; !slices.Equal(got, want) {
		t.Errorf("refused = %v, want %v", got, want)
	}
}

func refusedAddrs(t *testing.T, refused []refusal) []string {
	t.Helper()
	var got []string
	for _, r := range refused {
		got = append(got, r.addr)
		if r.why == "" {
			t.Errorf("refusal of %s gives no reason", r.addr)
		}
	}
	return got
}

// TestClusterIPs: every address of every mon, mgr and OSD, public and
// cluster, v1 and v2, IPv4 and IPv6, is the cluster's.
func TestClusterIPs(t *testing.T) {
	monDump := `{"mons":[
		{"name":"a","public_addrs":{"addrvec":[{"type":"v2","addr":"10.1.0.1:3300","nonce":0},{"type":"v1","addr":"10.1.0.1:6789","nonce":0}]}},
		{"name":"b","public_addrs":{"addrvec":[{"type":"v2","addr":"[fd01::2]:3300","nonce":0}]}}]}`
	mgrDump := `{"active_addrs":{"addrvec":[{"type":"v2","addr":"10.2.0.1:6800","nonce":7},{"type":"v1","addr":"10.2.0.11:6801","nonce":7}]},
		"active_clients":[{"name":"libcephsqlite","addrvec":[{"type":"v2","addr":"10.2.0.12:0","nonce":9}]}],
		"standbys":[{"gid":4,"name":"y"}]}`
	osdDump := `{"osds":[
		{"osd":0,"public_addrs":{"addrvec":[{"type":"v2","addr":"10.3.0.1:6802","nonce":1},{"type":"v1","addr":"10.3.0.1:6803","nonce":1}]},
		 "cluster_addrs":{"addrvec":[{"type":"v2","addr":"10.4.0.1:6804","nonce":1}]},
		 "heartbeat_back_addrs":{"addrvec":[{"type":"v2","addr":"10.4.0.2:6805","nonce":1}]},
		 "heartbeat_front_addrs":{"addrvec":[{"type":"v2","addr":"10.3.0.2:6806","nonce":1}]}},
		{"osd":1,"public_addrs":{"addrvec":[{"type":"v2","addr":"[fd03::1]:6802","nonce":1}]},"cluster_addrs":{"addrvec":[{"type":"v2","addr":"[fd04::1]:6804","nonce":1}]}},
		{"osd":2,"public_addrs":{"addrvec":[]},"cluster_addrs":{"addrvec":[]}}],
		"blocklist":{"10.9.0.1:0/1":"2026-12-10T10:00:00.000000+0000"}}`
	ips, err := clusterIPs([]byte(monDump), []byte(mgrDump), []byte(osdDump))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"10.1.0.1", "fd01::2", "10.2.0.1", "10.2.0.11", "10.2.0.12", "10.3.0.1", "10.4.0.1", "10.4.0.2", "10.3.0.2", "fd03::1", "fd04::1"}
	var got []string
	for _, ip := range ips {
		got = append(got, ip.String())
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(slices.Compact(got), want) {
		t.Fatalf("cluster IPs %v, want %v", got, want)
	}
	if _, err := clusterIPs([]byte(`{"mons":[]}`), []byte(mgrDump), []byte(osdDump)); err == nil {
		t.Fatal("a mon dump without monitors was accepted")
	}
}

// TestFenceNeverBlocklistsTheClusterOrTheProvidersHost: a lost host's
// addresses that are a monitor's (from mon dump), a mgr's or an OSD's, or
// any of the provider host's own (every interface, not only its
// connection's 127.0.0.1), are never blocklisted; a documentation address
// next to them is.
func TestFenceNeverBlocklistsTheClusterOrTheProvidersHost(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	publishKey(t, rt, id, 1)

	addrs := []string{"192.0.2.30"}
	removeRangesLater(t, "192.0.2.30/32")
	admin := cephtest.Shared(t).Admin(t)
	for _, cmd := range []string{"mon dump", "mgr dump", "osd dump"} {
		out, info, err := admin.MonCommand(fmt.Appendf(nil, `{"prefix":%q,"format":"json"}`, cmd))
		if err != nil {
			t.Fatalf("%s: %v (%s)", cmd, err, info)
		}
		var vecs []string
		collectAddrvecs(t, out, &vecs)
		if len(vecs) == 0 {
			t.Fatalf("%s names no address", cmd)
		}
		for _, a := range vecs {
			ip, err := addrIP(a)
			if err != nil {
				t.Fatal(err)
			}
			addrs = append(addrs, ip.String())
		}
	}
	local, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	var locals []string
	for _, a := range local {
		if p, err := netip.ParsePrefix(a.String()); err == nil {
			locals = append(locals, p.Addr().String())
		}
	}
	t.Logf("the provider host's addresses: %v", locals)
	addrs = append(addrs, locals...)

	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost", HostAddresses: addrs}); err != nil {
		t.Fatalf("Fence: %v", err)
	}
	ranges := blocklistedRanges(t)
	if !slices.Contains(ranges, "192.0.2.30:0/32") {
		t.Errorf("the documentation address is not blocklisted: %v", ranges)
	}
	for _, a := range addrs[1:] {
		ip := netip.MustParseAddr(a)
		r := netip.AddrPortFrom(ip, 0).String() + "/" + strconv.Itoa(ip.BitLen())
		if slices.Contains(ranges, r) {
			t.Errorf("Fence blocklisted %s, the cluster's or the provider host's", r)
		}
	}
	if !probe(t, rt) {
		t.Fatal("the provider is not ready after the Fence")
	}
}

// collectAddrvecs appends every addr of every addrvec in the JSON out.
func collectAddrvecs(t *testing.T, out []byte, into *[]string) {
	t.Helper()
	var walk func(v any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			if vec, ok := v["addrvec"].([]any); ok {
				for _, e := range vec {
					if m, ok := e.(map[string]any); ok {
						if a, ok := m["addr"].(string); ok {
							*into = append(*into, a)
						}
					}
				}
			}
			for _, x := range v {
				walk(x)
			}
		case []any:
			for _, x := range v {
				walk(x)
			}
		}
	}
	var v any
	if err := json.Unmarshal(out, &v); err != nil {
		t.Fatal(err)
	}
	walk(v)
}

// errnoErr is a Ceph error with an errno, as go-ceph returns one.
type errnoErr int

func (e errnoErr) Error() string  { return fmt.Sprintf("ret=%d", int(e)) }
func (e errnoErr) ErrorCode() int { return int(e) }

// TestBlocklistHostRanges: a range the monitors refuse as invalid (EINVAL)
// is skipped, and the others are still blocklisted; any other error fails
// the Fence, which core retries.
func TestBlocklistHostRanges(t *testing.T) {
	var added []string
	add := func(answers map[string]error) func(string) error {
		added = nil
		return func(cidr string) error {
			added = append(added, cidr)
			if err := answers[cidr]; err != nil {
				return fmt.Errorf("mon command osd blocklist: %w", err)
			}
			return nil
		}
	}
	done, skipped, err := blocklistHostRanges([]string{"192.0.2.1/32", "192.0.2.2/32", "192.0.2.3/32"},
		add(map[string]error{"192.0.2.2/32": errnoErr(-int(syscall.EINVAL))}))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(done, []string{"192.0.2.1/32", "192.0.2.3/32"}) || !slices.Equal(added, []string{"192.0.2.1/32", "192.0.2.2/32", "192.0.2.3/32"}) {
		t.Errorf("blocklisted %v (tried %v)", done, added)
	}
	if len(skipped) != 1 || skipped[0].addr != "192.0.2.2/32" || skipped[0].why == "" {
		t.Errorf("skipped %v", skipped)
	}
	for _, transient := range []error{errnoErr(-int(syscall.ETIMEDOUT)), errnoErr(-int(syscall.EAGAIN)), errors.New("no errno")} {
		if _, _, err := blocklistHostRanges([]string{"192.0.2.1/32", "192.0.2.2/32"}, add(map[string]error{"192.0.2.1/32": transient})); err == nil {
			t.Errorf("%v did not fail", transient)
		}
	}
}

// TestCephRefusesAnInvalidRangeWithEINVAL: the monitors answer EINVAL to
// a range they cannot parse (the review's ::/0 and 0.0.0.0/0, which Go
// parses), which is what blocklistHostRanges skips.
func TestCephRefusesAnInvalidRangeWithEINVAL(t *testing.T) {
	c, _ := testStore(t)
	for _, cidr := range []string{"::/0", "0.0.0.0/0"} {
		if err := c.blocklistRange(cidr, time.Second); errno(err) != int(syscall.EINVAL) {
			t.Errorf("blocklisting %s: %v, want EINVAL", cidr, err)
		}
	}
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

// removeRangesLater releases, when the test ends, every fence obligation
// on the blocklist ranges of cidrs, which removes them: they last until
// 2106.
func removeRangesLater(t testing.TB, cidrs ...string) {
	t.Helper()
	keys := map[string]bool{}
	for _, cidr := range cidrs {
		key, err := entryKey(true, cidr)
		if err != nil {
			t.Fatal(err)
		}
		keys[key] = true
	}
	cfg := testConfig(t)
	t.Cleanup(func() {
		releaseWhere(t, cfg, func(o FenceObligation) bool {
			return keys[o.Entry]
		})
	})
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

// TestFenceNeverBlocklistsTheProviderOrTheMonitors: the provider and the
// monitors of the test cluster are on 127.0.0.1. A lost host's addresses
// that are theirs are refused, and so is every range wider than one
// address (the review's 127.0.0.4/30 cut off a healthy client at
// 127.0.0.6); the single addresses are blocklisted, again on a repeated
// Fence; and the provider still works.
func TestFenceNeverBlocklistsTheProviderOrTheMonitors(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	publishKey(t, rt, id, 1)
	removeRangesLater(t, "192.0.2.10/32", "2001:db8::10/128")
	for range 2 {
		_, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{
			VolumeId: id, UpToEpoch: 1, Reason: "HostLost",
			HostAddresses: []string{"127.0.0.1", "127.0.0.0/8", "0.0.0.0/0", "::/0", "127.0.0.4/30", "198.51.100.0/24", "2001:db8::/64", "192.0.2.10", "2001:db8::10"},
		})
		if err != nil {
			t.Fatalf("Fence: %v", err)
		}
		ranges := blocklistedRanges(t)
		for _, want := range []string{"192.0.2.10:0/32", "[2001:db8::10]:0/128"} {
			if !slices.Contains(ranges, want) {
				t.Errorf("range %s is not blocklisted: %v", want, ranges)
			}
		}
		for _, r := range ranges {
			if strings.HasPrefix(r, "127.") || strings.HasPrefix(r, "0.0.0.0") {
				t.Fatalf("Fence blocklisted the provider's and the monitors' addresses: %s", r)
			}
			if !strings.HasSuffix(r, "/32") && !strings.HasSuffix(r, "/128") {
				t.Fatalf("Fence blocklisted a range wider than one address: %s", r)
			}
		}
	}
	newReadyVolume(t, rt)
	if !probe(t, rt) {
		t.Fatal("the provider is not ready after the Fence")
	}
}

// TestFenceCutsOffALostHostsZombie is the re-review's zombie: a client of
// a lost host read its volume, then froze (SIGSTOP: a partition). Its
// monitor session timed out and its watch expired, so Fence found nothing
// of it to blocklist, and deleted its user; but its tickets still worked.
// After the recovery (a Publish at a higher epoch, the new holder writing)
// it thawed and wrote. The zombie, a qemu-io, reaches the cluster from a
// loopback address of its own (testdata/bindaddr.c), as a client of
// another host would.
//
// Without host_addresses (the control: a Fence of a host not known to be lost, and
// this provider before it fenced by address) the zombie's write lands;
// with the zombie's address in host_addresses it fails.
func TestFenceCutsOffALostHostsZombie(t *testing.T) {
	preload := buildBindShim(t)
	// Sessions of clients that send nothing for 20 s close: every live
	// client pings its monitor each 10 s (mon_client_ping_interval).
	setConfig(t, "mon", "mon_session_timeout", "20")
	t.Run("without host_addresses the zombie writes", func(t *testing.T) {
		t.Parallel()
		if err := zombie(t, preload, "127.0.0.3", zombieFenced); err != nil {
			t.Fatalf("the control's zombie did not write (%v): the test no longer reproduces the gap", err)
		}
	})
	t.Run("a zombie that a repeated AuthorizeHost saw is cut off by address", func(t *testing.T) {
		t.Parallel()
		if err := zombie(t, preload, "127.0.0.4", zombieSeen); err == nil {
			t.Fatal("the zombie wrote after the recovery")
		} else {
			t.Logf("the zombie's write: %v", err)
		}
	})
	t.Run("a zombie that a repeated AuthorizeHost saw is cut off by a newer binding", func(t *testing.T) {
		t.Parallel()
		if err := zombie(t, preload, "127.0.0.5", zombieRebound); err == nil {
			t.Fatal("the zombie of the earlier binding wrote after the newer one was authorized")
		} else {
			t.Logf("the zombie's write: %v", err)
		}
	})
	t.Run("with host_addresses the zombie is cut off", func(t *testing.T) {
		t.Parallel()
		if err := zombie(t, preload, "127.0.0.2", zombieHostFenced); err == nil {
			t.Fatal("the zombie of the lost host wrote after the recovery")
		} else {
			t.Logf("the zombie's write: %v", err)
		}
	})
}

// zombieRecovery is how zombie's volume is recovered.
type zombieRecovery int

const (
	// zombieFenced: a Fence without the host's addresses.
	zombieFenced zombieRecovery = iota
	// zombieHostFenced: a Fence with them.
	zombieHostFenced
	// zombieSeen: a Fence without them, but AuthorizeHost was repeated
	// while the zombie was connected, as core does at every resync.
	zombieSeen
	// zombieRebound: likewise, and no Fence: the attachment is bound to
	// another host.
	zombieRebound
)

// zombie runs the scenario with the zombie on ip, and returns nil if its
// write after the recovery landed.
func zombie(t *testing.T, preload, ip string, recovery zombieRecovery) error {
	c := cephtest.Shared(t)
	cfg := testConfig(t)
	cfg.FenceSessionGrace = time.Second
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	att := newAttachmentID()
	t.Cleanup(func() { _ = unpublish(rt, att, id) })
	if _, err := rt.Publish(t.Context(), publishReq(att, id, 1, active)); err != nil {
		t.Fatal(err)
	}
	bound := bindReq(publishReq(att, id, 1, active))
	bound.Addresses = []string{ip}
	auth, err := rt.AuthorizeHost(t.Context(), bound)
	if err != nil {
		t.Fatal(err)
	}
	key := string(auth.GetCredential())
	entity := "client." + rbdconn.User(att, 1)

	dir := t.TempDir()
	keyring, conf := filepath.Join(dir, "keyring"), filepath.Join(dir, "ceph.conf")
	if err := os.WriteFile(keyring, fmt.Appendf(nil, "[%s]\n\tkey = %s\n", entity, secretOf(key)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(conf, fmt.Appendf(nil, "[global]\nfsid = %s\nmon_host = %s\nkeyring = %s\n", c.FSID, c.MonHost, keyring), 0o600); err != nil {
		t.Fatal(err)
	}
	src := fmt.Sprintf(`json:{"driver":"raw","file":{"driver":"rbd","pool":%q,"namespace":%q,"image":%q,"user":%q,"conf":%q}}`,
		c.Pool, id, ImageName, rbdconn.User(att, 1), conf)
	z := startQemuIO(t, src, "PATH="+os.Getenv("PATH"), "LD_PRELOAD="+preload, "ECTOBASE_TEST_BIND_ADDR="+ip)
	if out := z.do(t, "read -P 0 0 4k", "read 4096/4096", "failed"); !strings.Contains(out, "read 4096/4096") {
		t.Fatalf("the zombie's first read: %s", out)
	}
	// It reaches the cluster from ip.
	ss, err := rt.cluster.sessions()
	if err != nil {
		t.Fatal(err)
	}
	if i := slices.IndexFunc(ss, func(s monSession) bool { return s.Entity == entity }); i < 0 || len(ss[i].Addrs) == 0 || !strings.HasPrefix(ss[i].Addrs[0], ip+":") {
		t.Fatalf("the zombie's monitor session is not from %s: %v", ip, ss)
	}

	if recovery == zombieSeen || recovery == zombieRebound {
		rt.sessionCache.forget()
		if again, err := rt.AuthorizeHost(t.Context(), bound); err != nil || string(again.GetCredential()) != key {
			t.Fatalf("a repeated AuthorizeHost beside the running client: %v, want the same credential", err)
		}
	}

	// The partition: its session and its watch go.
	z.signal(t, syscall.SIGSTOP)
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		ss, err := rt.cluster.sessions()
		if err != nil {
			t.Fatal(err)
		}
		ws, err := rt.cluster.watchers(ioctx.IOContext)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(ss, func(s monSession) bool { return s.Entity == entity }) && len(ws) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the frozen zombie kept its session or its watch for 2 min (watchers %v)", ws)
		}
		time.Sleep(time.Second)
	}

	// The recovery.
	var nkey string
	if recovery == zombieRebound {
		next := proto.CloneOf(bound)
		next.Host, next.Addresses, next.BindingRevision = &corev1alpha1.HostIncarnation{Name: "host-b", Uid: "host-b-uid"}, []string{testHostAddr}, 2
		auth, err := rt.AuthorizeHost(t.Context(), next)
		if err != nil {
			t.Fatal(err)
		}
		nkey = string(auth.GetCredential())
	} else {
		req := &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1, Reason: "HostLost"}
		if recovery == zombieHostFenced {
			req.HostAddresses = []string{ip}
			removeRangesLater(t, ip+"/32")
		}
		if _, err := rt.Fence(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		_, nkey = publishKey(t, rt, id, 2)
	}
	img, err := openAs(t, nkey, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = img.Close() })
	holder := bytes.Repeat([]byte{0x11}, 4096)
	if _, err := img.WriteAt(holder, 0); err != nil {
		t.Fatalf("the new holder's write: %v", err)
	}

	// The zombie thaws and writes.
	z.signal(t, syscall.SIGCONT)
	out := z.do(t, "write -P 0x66 0 4k", "wrote 4096/4096", "failed")
	data := readImage(t, id, 4096)
	switch {
	case strings.Contains(out, "wrote 4096/4096") && bytes.Equal(data, bytes.Repeat([]byte{0x66}, 4096)):
		return nil
	case strings.Contains(out, "wrote 4096/4096"):
		t.Fatalf("the zombie reports its write, but the image does not hold it")
	case !bytes.Equal(data, holder):
		t.Fatalf("the zombie's write failed (%s), but the new holder's data is gone", strings.TrimSpace(out))
	}
	return fmt.Errorf("%s", strings.TrimSpace(out))
}

// buildBindShim compiles testdata/bindaddr.c into an LD_PRELOAD library.
func buildBindShim(t *testing.T) string {
	t.Helper()
	cc := os.Getenv("CC")
	if cc == "" {
		cc = "cc"
	}
	src, err := filepath.Abs("testdata/bindaddr.c")
	if err != nil {
		t.Fatal(err)
	}
	so := filepath.Join(t.TempDir(), "bindaddr.so")
	if out, err := exec.Command(cc, "-shared", "-fPIC", "-o", so, src, "-ldl").CombinedOutput(); err != nil {
		t.Fatalf("building the bind shim: %v: %s", err, out)
	}
	return so
}

// setConfig sets option name of who (mon, osd, osd.0, ...) to value until
// the test ends.
func setConfig(t *testing.T, who, name, value string) {
	t.Helper()
	conn := cephtest.Shared(t).Admin(t)
	run := func(cmd map[string]any) {
		b, _ := json.Marshal(cmd)
		if _, info, err := conn.MonCommand(b); err != nil {
			t.Fatalf("%v: %v (%s)", cmd, err, info)
		}
	}
	run(map[string]any{"prefix": "config set", "who": who, "name": name, "value": value})
	t.Cleanup(func() { run(map[string]any{"prefix": "config rm", "who": who, "name": name}) })
}

// qemuIO is an interactive qemu-io.
type qemuIO struct {
	cmd   *exec.Cmd
	stdin io.Writer
	mu    sync.Mutex
	out   strings.Builder
}

func startQemuIO(t *testing.T, src string, env ...string) *qemuIO {
	t.Helper()
	q := &qemuIO{cmd: exec.Command("qemu-io", src)}
	q.cmd.Env = env
	stdin, err := q.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	q.stdin = stdin
	stdout, err := q.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	q.cmd.Stderr = q.cmd.Stdout
	if err := q.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// It quits, closing the image: a killed client's watch would linger
	// for 30 s, and the volume's deletion find it IN_USE.
	t.Cleanup(func() {
		_ = q.cmd.Process.Signal(syscall.SIGCONT)
		_, _ = io.WriteString(stdin, "quit\n")
		done := make(chan struct{})
		go func() { _ = q.cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			_ = q.cmd.Process.Kill()
			<-done
		}
	})
	go func() {
		r := bufio.NewReader(stdout)
		buf := make([]byte, 4096)
		for {
			n, err := r.Read(buf)
			q.mu.Lock()
			q.out.Write(buf[:n])
			q.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return q
}

// do sends command, and returns qemu-io's output after it once it holds
// one of until, or after a minute.
func (q *qemuIO) do(t *testing.T, command string, until ...string) string {
	t.Helper()
	q.mu.Lock()
	from := q.out.Len()
	q.mu.Unlock()
	if _, err := io.WriteString(q.stdin, command+"\n"); err != nil {
		t.Fatalf("qemu-io %q: %v", command, err)
	}
	deadline := time.Now().Add(time.Minute)
	for {
		q.mu.Lock()
		out := q.out.String()[from:]
		q.mu.Unlock()
		if slices.ContainsFunc(until, func(s string) bool { return strings.Contains(out, s) }) || time.Now().After(deadline) {
			return out
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (q *qemuIO) signal(t *testing.T, sig syscall.Signal) {
	t.Helper()
	if err := q.cmd.Process.Signal(sig); err != nil {
		t.Fatal(err)
	}
}
