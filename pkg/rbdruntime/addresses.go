// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
)

// refusal is an address of a host that a credential is not scoped to, and why.
type refusal struct{ addr, why string }

// hostRanges returns each address of a host as a /32 or /128, once and in order: a
// plain IP (or a /32 or /128, which is one), an IPv4-mapped one as IPv4. It refuses
// the others: what does not parse, a range wider than one address, an unspecified,
// multicast or zoned address, or one outside every storage network, if there are any
// (Config.StorageCIDRs).
func hostRanges(addrs []string, storage []netip.Prefix) ([]string, []refusal) {
	var ranges []string
	var refused []refusal
	seen := map[netip.Addr]bool{}
	for _, a := range addrs {
		ip, err := hostIP(a)
		if err == nil && len(storage) > 0 && !slices.ContainsFunc(storage, func(p netip.Prefix) bool { return p.Contains(ip) }) {
			err = fmt.Errorf("%s is outside the storage networks %v", ip, storage)
		}
		if err != nil {
			refused = append(refused, refusal{a, err.Error()})
			continue
		}
		if !seen[ip] {
			seen[ip] = true
			ranges = append(ranges, netip.PrefixFrom(ip, ip.BitLen()).String())
		}
	}
	return ranges, refused
}

// hostIP parses a host's address: a plain IP, or a /32 or /128
// prefix. An IPv4-mapped IPv6 address is its IPv4 address.
func hostIP(a string) (netip.Addr, error) {
	var ip netip.Addr
	if strings.Contains(a, "/") {
		p, err := netip.ParsePrefix(a)
		if err != nil {
			return netip.Addr{}, fmt.Errorf("not an IP: %w", err)
		}
		if p.Bits() != p.Addr().BitLen() {
			return netip.Addr{}, fmt.Errorf("a range wider than one address (/%d): want a single IP", p.Bits())
		}
		ip = p.Addr()
	} else {
		var err error
		if ip, err = netip.ParseAddr(a); err != nil {
			return netip.Addr{}, fmt.Errorf("not an IP: %w", err)
		}
	}
	switch {
	case ip.Zone() != "":
		return netip.Addr{}, errors.New("a zoned address")
	case ip.IsUnspecified():
		return netip.Addr{}, errors.New("the unspecified address")
	case ip.IsMulticast():
		return netip.Addr{}, errors.New("a multicast address")
	}
	return ip.Unmap(), nil
}

// realIPs are addresses that somebody has: every one of the provider's host (each
// interface's, and its connection's as the cluster sees it, which NAT may make
// another) and of the cluster's daemons (clusterIPs). No client's may be one.
func (c *cluster) realIPs() ([]netip.Addr, error) {
	self, err := addrIP(c.addr())
	if err != nil {
		return nil, fmt.Errorf("the provider's own address %q: %w", c.addr(), err)
	}
	ips := []netip.Addr{self}
	local, err := localIPs()
	if err != nil {
		return nil, err
	}
	ips = append(ips, local...)
	var dumps [3][]byte
	for i, prefix := range []string{"mon dump", "mgr dump", "osd dump"} {
		if dumps[i], err = c.mon(map[string]any{"prefix": prefix, "format": "json"}); err != nil {
			return nil, err
		}
	}
	cluster, err := clusterIPs(dumps[0], dumps[1], dumps[2])
	if err != nil {
		return nil, err
	}
	return append(ips, cluster...), nil
}

// localIPs returns the IP of every interface of the provider's host.
func localIPs() ([]netip.Addr, error) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, fmt.Errorf("the provider host's addresses: %w", err)
	}
	var ips []netip.Addr
	for _, a := range addrs {
		var ip net.IP
		switch a := a.(type) {
		case *net.IPNet:
			ip = a.IP
		case *net.IPAddr:
			ip = a.IP
		}
		if addr, ok := netip.AddrFromSlice(ip); ok {
			ips = append(ips, addr.Unmap())
		}
	}
	return ips, nil
}

// clusterIPs returns the IP of every address the cluster maps name for a
// daemon: each monitor's (mon dump), the active mgr's and its clients'
// (mgr dump), and each OSD's public, cluster and heartbeat addresses (the
// osds of osd dump), v1 and v2. An address of type none (a daemon never
// up) is skipped; mon dump must name a monitor.
func clusterIPs(monDump, mgrDump, osdDump []byte) ([]netip.Addr, error) {
	var mons struct {
		Mons []json.RawMessage `json:"mons"`
	}
	if err := json.Unmarshal(monDump, &mons); err != nil {
		return nil, fmt.Errorf("decoding mon dump: %w", err)
	}
	if len(mons.Mons) == 0 {
		return nil, errors.New("mon dump names no monitor")
	}
	var osds struct {
		OSDs json.RawMessage `json:"osds"`
	}
	if err := json.Unmarshal(osdDump, &osds); err != nil {
		return nil, fmt.Errorf("decoding osd dump: %w", err)
	}
	var ips []netip.Addr
	for _, d := range []struct {
		what string
		dump []byte
	}{{"mon dump", monDump}, {"mgr dump", mgrDump}, {"osd dump", osds.OSDs}} {
		var v any
		if err := json.Unmarshal(d.dump, &v); err != nil {
			return nil, fmt.Errorf("decoding %s: %w", d.what, err)
		}
		for _, a := range addrvecs(v) {
			ip, err := addrIP(a)
			if err != nil {
				return nil, fmt.Errorf("an address in %s, %q: %w", d.what, a, err)
			}
			ips = append(ips, ip)
		}
	}
	return ips, nil
}

// addrvecs returns the addr of every entry, but of type none, of every
// addrvec in a decoded JSON value.
func addrvecs(v any) []string {
	var out []string
	switch v := v.(type) {
	case map[string]any:
		if vec, ok := v["addrvec"].([]any); ok {
			for _, e := range vec {
				m, _ := e.(map[string]any)
				a, _ := m["addr"].(string)
				if typ, _ := m["type"].(string); a != "" && typ != "none" {
					out = append(out, a)
				}
			}
		}
		for _, k := range slices.Sorted(maps.Keys(v)) {
			out = append(out, addrvecs(v[k])...)
		}
	case []any:
		for _, x := range v {
			out = append(out, addrvecs(x)...)
		}
	}
	return out
}

// addrIP returns the IP of a Ceph address: [type:]ip:port[/nonce].
func addrIP(a string) (netip.Addr, error) {
	a, _, _ = strings.Cut(bareAddr(a), "/")
	host, _, err := net.SplitHostPort(a)
	if err != nil {
		return netip.Addr{}, err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, err
	}
	return ip.Unmap(), nil
}

// blocklistRange adds a CIDR range to the OSD blocklist for expire: every
// client at an address in it is refused (Ceph 17 and later, `osd
// blocklist range add`). Adding a range that is listed already leaves it,
// and its expiry, as they are.
func (c *cluster) blocklistRange(cidr string, expire time.Duration) error {
	_, err := c.mon(map[string]any{
		"prefix": "osd blocklist", "range": "range", "blocklistop": "add", "addr": cidr,
		"expire": json.Number(strconv.FormatFloat(expire.Seconds(), 'f', 1, 64)),
	})
	return err
}
