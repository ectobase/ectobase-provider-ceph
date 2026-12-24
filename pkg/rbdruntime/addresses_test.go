// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"net/netip"
	"slices"
	"syscall"
	"testing"
	"time"
)

func TestHostRanges(t *testing.T) {
	ranges, refused := hostRanges([]string{
		"10.0.0.7", "10.0.0.7", // twice: one range
		"10.0.0.9/32", // a /32 is the plain IP
		"fd00::7",
		"2001:db8::10/128",
		"::ffff:10.0.0.8",     // IPv4-mapped: as IPv4
		"::ffff:10.0.0.7/128", // likewise, and a duplicate
		"10.0.1.0/24",         // wider than one address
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
	}, nil)
	want := []string{"10.0.0.7/32", "10.0.0.9/32", "fd00::7/128", "2001:db8::10/128", "10.0.0.8/32"}
	if !slices.Equal(ranges, want) {
		t.Errorf("ranges = %v, want %v", ranges, want)
	}
	wantRefused := []string{"10.0.1.0/24", "127.0.0.4/30", "2001:db8::/64", "0.0.0.0/0", "::/0",
		"0.0.0.0", "::", "224.0.0.1", "fe80::1%eth0", "not-an-address", "10.0.0.9/33"}
	if got := refusedAddrs(t, refused); !slices.Equal(got, wantRefused) {
		t.Errorf("refused = %v, want %v", got, wantRefused)
	}
}

// TestHostRangesWithinTheStorageCIDRs: with storage CIDRs, an address
// outside every one is refused.
func TestHostRangesWithinTheStorageCIDRs(t *testing.T) {
	storage := []netip.Prefix{netip.MustParsePrefix("10.20.0.0/16"), netip.MustParsePrefix("fd20::/64")}
	ranges, refused := hostRanges([]string{"10.20.3.4", "10.21.0.1", "fd20::5", "fd21::5", "192.0.2.1", "::ffff:10.20.9.9"}, storage)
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

// TestCephRefusesAnInvalidRangeWithEINVAL: the monitors answer EINVAL to
// a range they cannot parse (the review's ::/0 and 0.0.0.0/0, which Go
// parses).
func TestCephRefusesAnInvalidRangeWithEINVAL(t *testing.T) {
	c, _ := testStore(t)
	for _, cidr := range []string{"::/0", "0.0.0.0/0"} {
		if err := c.blocklistRange(cidr, time.Second); errno(err) != int(syscall.EINVAL) {
			t.Errorf("blocklisting %s: %v, want EINVAL", cidr, err)
		}
	}
}
