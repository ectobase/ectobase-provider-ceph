// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
)

// TestRandomAddr: the addresses are all over the range, and only there, and none is
// the first of it or the broadcast address.
func TestRandomAddr(t *testing.T) {
	for _, within := range []netip.Prefix{clientRange4, clientRange6, netip.MustParsePrefix("127.64.0.0/10"), netip.MustParsePrefix("255.255.255.248/29"), netip.MustParsePrefix("fd00:1:2::/47")} {
		var ones, zeros [16]byte
		for range 2000 {
			ip := randomAddr(within)
			if !within.Contains(ip) || ip == within.Addr() || ip.String() == "255.255.255.255" {
				t.Fatalf("%s: drew %s", within, ip)
			}
			for i, b := range ip.AsSlice() {
				ones[i], zeros[i] = ones[i]|b, zeros[i]|^b
			}
		}
		for bit := within.Bits(); bit < within.Addr().BitLen(); bit++ {
			if m := byte(0x80 >> (bit % 8)); ones[bit/8]&m == 0 || zeros[bit/8]&m == 0 {
				t.Errorf("%s: bit %d never changes", within, bit)
			}
		}
	}
}

func TestClientEntry(t *testing.T) {
	for ip, want := range map[string]string{"241.2.3.4": "241.2.3.4:0/0", "100::1:2": "[100::1:2]:0/0"} {
		a := netip.MustParseAddr(ip)
		key, err := entryKey(false, clientEntry(a))
		if clientEntry(a) != want || err != nil || key != clientKey(a) {
			t.Errorf("%s: entry %s, key %q (%v)", ip, clientEntry(a), key, err)
		}
		if e := (&fenceEntry{Addr: clientEntry(a)}); !e.ofClients() {
			t.Errorf("%s is not an entry for a client's address", e.Addr)
		}
	}
	for _, e := range []*fenceEntry{{Addr: "10.0.0.1:0/17"}, {Addr: "10.0.0.1/32", Range: true}} {
		if e.ofClients() {
			t.Errorf("%s is taken for an entry for a client's address", e.Addr)
		}
	}
}

func TestMonitorFamily(t *testing.T) {
	monmap := func(addrs ...string) json.RawMessage {
		var mons []string
		for _, a := range addrs {
			mons = append(mons, fmt.Sprintf(`{"name":"m","public_addrs":{"addrvec":[{"type":"v2","addr":%q,"nonce":0},{"type":"none","addr":"-","nonce":0}]},"addr":%q}`, a, a+"/0"))
		}
		return json.RawMessage(`{"mons":[` + strings.Join(mons, ",") + `]}`)
	}
	for _, c := range []struct {
		monmap json.RawMessage
		v4     bool
		err    string
	}{
		{monmap: monmap("10.0.0.1:3300", "10.0.0.2:3300"), v4: true},
		{monmap: monmap("[fd01::1]:3300")},
		{monmap: monmap("10.0.0.1:3300", "[fd01::1]:3300"), err: "at IPv4 and at IPv6"},
		{monmap: monmap(), err: "no address"},
		{monmap: json.RawMessage(`[`), err: "decoding"},
	} {
		v4, err := monitorFamily(c.monmap)
		if v4 != c.v4 || (err == nil) != (c.err == "") || err != nil && !strings.Contains(err.Error(), c.err) {
			t.Errorf("%s: v4 %v, %v; want %v, %q", c.monmap, v4, err, c.v4, c.err)
		}
	}
}

// TestEveryCredentialHasAnAddressOfItsOwn: a repeat answers the same one. Another
// binding, a user made anew, and the target of a migration have others. None that is
// on the volume's record, or on the cluster's fence record, is given again.
func TestEveryCredentialHasAnAddressOfItsOwn(t *testing.T) {
	// So small a range that whoever does not look finds a taken one.
	cfg := testConfig(t)
	cfg.ClientRange = netip.MustParsePrefix("127.99.7.0/29") // Seven to draw.
	rt := newRuntimeWith(t, cfg)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	first := authorize(t, rt, f.req)
	if again := authorize(t, newRuntimeWith(t, cfg), f.req); again != first {
		t.Fatal("a repeat answers another credential")
	}
	seen := map[netip.Addr]string{addressOf(t, first): "the first"}
	take := func(what, credential string) {
		t.Helper()
		ip := addressOf(t, credential)
		if !cfg.ClientRange.Contains(ip) || seen[ip] != "" {
			t.Fatalf("%s has the address %s, which is not free: %v", what, ip, seen)
		}
		seen[ip] = what
	}
	tgt := publishReq(newAttachmentID(), f.vol, 2, target)
	t.Cleanup(func() { _ = unpublish(rt, tgt.GetAttachmentId(), f.vol) })
	if _, err := rt.Publish(t.Context(), tgt); err != nil {
		t.Fatal(err)
	}
	take("the target", authorize(t, rt, bindReq(tgt)))
	if err := cephtest.Shared(t).RemoveUser(usersOf(t, f.att)[0]); err != nil {
		t.Fatal(err)
	}
	take("a user made anew", authorize(t, rt, f.req))
	if rec, _ := recordOf(t, rt, f.vol); len(rec.Attachments[f.att].Addresses) != 2 {
		t.Fatalf("on record are %v, want also that of the user that vanished", rec.Attachments[f.att].Addresses)
	}
	fence(t, rt, f.vol, "Manual")
	for ip := range seen {
		if blocked := blockedNow(t, ip); blocked == (seen[ip] == "the target") {
			t.Fatalf("%s, of %s, is blocklisted: %v", ip, seen[ip], blocked)
		}
	}

	// Another volume: only what is blocked is not free.
	other := newBoundFixture(t, rt)
	releaseLater(t, rt, other.vol)
	free := 0
	for range 40 {
		ip := addressOf(t, authorize(t, rt, other.req))
		if blockedNow(t, ip) {
			t.Fatalf("the address %s was given though it is blocked", ip)
		}
		if seen[ip] == "" {
			free++
		}
		other.req = letGoFor(t, rt, rebound(other.req))
	}
	if free == 0 {
		t.Fatal("no address but those of the first volume was drawn")
	}
}

// TestNoAddressIsLeft: nobody gets access then, and the refusal says what to do.
func TestNoAddressIsLeft(t *testing.T) {
	cfg := testConfig(t)
	cfg.ClientRange = netip.MustParsePrefix("127.99.8.0/31")
	rt := newRuntimeWith(t, cfg)
	f, other := newBoundFixture(t, rt), newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	authorize(t, rt, f.req)
	fence(t, rt, f.vol, "Manual")
	_, err := rt.AuthorizeHost(t.Context(), other.req)
	expectReason(t, err, eristatus.ReasonProviderNotReady, "AuthorizeHost with no address left")
	if !strings.Contains(err.Error(), "--client-range") || len(usersOf(t, other.att)) != 0 {
		t.Fatalf("the refusal %v, users %v", err, usersOf(t, other.att))
	}
}

// TestTheAddressIsOnRecordFirst: an address is on the volume's record before a user
// for it exists, so that whatever dies, a Fence finds it.
func TestTheAddressIsOnRecordFirst(t *testing.T) {
	rt := newRuntime(t)
	f := newBoundFixture(t, rt)
	releaseLater(t, rt, f.vol)
	reset := faults.Set("rbdruntime.grant.given", func() error {
		rec, err := recordRead(rt, f.vol)
		if err != nil {
			t.Error(err)
		} else if a := rec.Attachments[f.att]; !a.Binding.Address.IsValid() || a.Serial != 1 || len(usersOf(t, f.att)) != 1 {
			t.Errorf("on record as the user exists: %+v", a.Binding)
		}
		return errors.New("crash")
	})
	_, err := rt.AuthorizeHost(t.Context(), f.req)
	reset()
	if err == nil {
		t.Fatal("AuthorizeHost passed its fault")
	}
	credential := authorize(t, rt, f.req)
	if rec, _ := recordOf(t, rt, f.vol); rec.Attachments[f.att].Addresses[0] != addressOf(t, credential) {
		t.Fatalf("on record are %v, answered was %s", rec.Attachments[f.att].Addresses, addressOf(t, credential))
	}
}

// TestClientRangeOfRealAddresses: nobody gets access if something real may have the
// address of a client. A provider starts all the same if there are volumes already:
// their fences go on.
func TestClientRangeOfRealAddresses(t *testing.T) {
	c, err := cephtest.StartWith(t.Context(), cephtest.Options{Mons: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	cfg := testConfig(t)
	cfg.ConfPath, cfg.KeyringPath, cfg.Pool = c.ConfPath, c.KeyringPath, c.Pool
	for i, change := range []func(*Config){
		func(c *Config) { c.ClientRange = netip.MustParsePrefix("127.0.0.0/8") },
		func(c *Config) { c.StorageCIDRs = []netip.Prefix{netip.MustParsePrefix("127.65.0.0/16")} },
		func(c *Config) { c.ClientRange = clientRange6 },
	} {
		what := []string{"a monitor in the range", "a storage network in the range", "a range of the other family"}[i]
		bad := cfg
		bad.StateDir = t.TempDir()
		change(&bad)
		if rt, err := New(bad); err == nil {
			rt.Close()
			t.Fatalf("a first provider starts with %s", what)
		}
	}
	good := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, good)
	pub := publishReq(newAttachmentID(), id, 1, active)
	t.Cleanup(func() { _ = unpublish(good, pub.GetAttachmentId(), id) })
	if _, err := good.Publish(t.Context(), pub); err != nil {
		t.Fatal(err)
	}
	for i, change := range []func(*Config){
		func(c *Config) { c.ClientRange = netip.MustParsePrefix("127.0.0.0/8") },
		func(c *Config) {
			c.StorageCIDRs = []netip.Prefix{netip.MustParsePrefix(testHostAddr + "/32"), netip.MustParsePrefix("127.65.0.0/16")}
		},
		func(c *Config) { c.ClientRange = clientRange6 },
	} {
		what := []string{"a monitor in the range", "a storage network in the range", "a range of the other family"}[i]
		bad := cfg
		bad.StateDir = t.TempDir()
		change(&bad)
		rt, err := New(bad)
		if err != nil {
			t.Errorf("with %s: a provider with volumes does not start: %v", what, err)
			continue
		}
		req := bindReq(pub)
		req.Addresses = []string{testHostAddr}
		_, err = rt.AuthorizeHost(t.Context(), req)
		expectReason(t, err, eristatus.ReasonProviderNotReady, "AuthorizeHost with "+what)
		if !strings.Contains(err.Error(), "range of the clients' addresses") {
			t.Errorf("the refusal with %s is of something else: %v", what, err)
		}
		if bad.ClientRange == clientRange6 {
			resp, err := rt.AssessHosts(t.Context(), &volumeruntimev1alpha1.AssessHostsRequest{Hosts: []*corev1alpha1.HostTarget{{Host: testHost()}}})
			if err != nil || resp.GetHosts()[0].GetReady() || resp.GetHosts()[0].GetReadyReason() != ReasonClientAddresses {
				t.Errorf("%s: AssessHosts: %v, %v", what, resp, err)
			}
			expectReason(t, rt.verifyIntegrity(t.Context(), "Promote", id), eristatus.ReasonProviderNotReady, what)
		}
		rt.Close()
	}
}
