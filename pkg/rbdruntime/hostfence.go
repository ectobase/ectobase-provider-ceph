// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

// fenceHosts cuts off every Ceph client at a lost host's addresses (the
// FenceRequest's host_addresses: core sets them only for the reasons
// HostLost and PoolLost): each address becomes an OSD blocklist range (a
// plain IP a /32 or /128) for Config.BlocklistDuration. That catches a
// client Fence cannot see by its entity: one of the host that had no
// monitor session, watch or lock at the Fence, but whose tickets still
// work once it is back (spec §10).
//
// An address that is, or whose range contains, the provider's own or a
// monitor's is refused, logged as an error, and the others are still
// blocklisted. A repeated Fence adds the ranges again: Ceph keeps an entry
// that exists, with its first expiry. Unfence removes none: the host is
// lost, and the ranges expire. It returns the ranges it blocklisted.
func (r *Runtime) fenceHosts(id string, addrs []string) ([]string, error) {
	if len(addrs) == 0 {
		return nil, nil
	}
	protected, err := r.cluster.protectedIPs()
	if err != nil {
		return nil, err
	}
	ranges, refused := hostRanges(addrs, protected)
	for _, ref := range refused {
		r.log.Error("not blocklisting a lost host's address", "volume", id, "addr", ref.addr, "why", ref.why)
	}
	for _, cidr := range ranges {
		r.log.Info("blocklisting a lost host's address range", "volume", id, "range", cidr, "expire", r.cfg.BlocklistDuration)
		if err := r.cluster.blocklistRange(cidr, r.cfg.BlocklistDuration); err != nil {
			return nil, err
		}
	}
	if err := r.cluster.blocklisted(len(ranges)); err != nil {
		return nil, err
	}
	return ranges, nil
}

// refusal is a host address Fence does not blocklist, and why.
type refusal struct{ addr, why string }

// hostRanges returns the blocklist range of each address (a plain IP or a
// CIDR; a plain IP is a /32 or /128, an IPv4-mapped one IPv4), once each
// and in order, and refuses the addresses that do not parse or whose range
// contains one of protected.
func hostRanges(addrs []string, protected []netip.Addr) ([]string, []refusal) {
	var ranges []string
	var refused []refusal
	seen := map[netip.Prefix]bool{}
	for _, a := range addrs {
		p, err := hostPrefix(a)
		if err != nil {
			refused = append(refused, refusal{a, err.Error()})
			continue
		}
		if i := indexContained(p, protected); i >= 0 {
			refused = append(refused, refusal{a, fmt.Sprintf("its range %s contains %s, the provider's or a monitor's", p, protected[i])})
			continue
		}
		if !seen[p] {
			seen[p] = true
			ranges = append(ranges, p.String())
		}
	}
	return ranges, refused
}

// hostPrefix parses a plain IP or a CIDR into its masked prefix.
func hostPrefix(a string) (netip.Prefix, error) {
	if strings.Contains(a, "/") {
		p, err := netip.ParsePrefix(a)
		if err != nil {
			return netip.Prefix{}, fmt.Errorf("not an IP or a CIDR: %w", err)
		}
		if p.Addr().Is4In6() && p.Bits() >= 96 {
			p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
		}
		return p.Masked(), nil
	}
	ip, err := netip.ParseAddr(a)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("not an IP or a CIDR: %w", err)
	}
	ip = ip.Unmap().WithZone("")
	return netip.PrefixFrom(ip, ip.BitLen()), nil
}

func indexContained(p netip.Prefix, ips []netip.Addr) int {
	for i, ip := range ips {
		if p.Contains(ip.Unmap()) {
			return i
		}
	}
	return -1
}

// protectedIPs are the IPs no host range may contain: the provider's own
// (its connection's address, as the cluster sees it) and every monitor's
// (mon dump). An error fails the Fence: it can prove no range safe.
func (c *cluster) protectedIPs() ([]netip.Addr, error) {
	self, err := addrIP(c.addr())
	if err != nil {
		return nil, fmt.Errorf("the provider's own address %q: %w", c.addr(), err)
	}
	ips := []netip.Addr{self}
	out, err := c.mon(map[string]any{"prefix": "mon dump", "format": "json"})
	if err != nil {
		return nil, err
	}
	var dump struct {
		Mons []struct {
			Name        string `json:"name"`
			PublicAddrs struct {
				Vec []struct {
					Addr string `json:"addr"`
				} `json:"addrvec"`
			} `json:"public_addrs"`
		} `json:"mons"`
	}
	if err := json.Unmarshal(out, &dump); err != nil {
		return nil, fmt.Errorf("decoding mon dump: %w", err)
	}
	if len(dump.Mons) == 0 {
		return nil, fmt.Errorf("mon dump names no monitor")
	}
	for _, m := range dump.Mons {
		for _, a := range m.PublicAddrs.Vec {
			ip, err := addrIP(a.Addr)
			if err != nil {
				return nil, fmt.Errorf("mon.%s's address %q: %w", m.Name, a.Addr, err)
			}
			ips = append(ips, ip)
		}
	}
	return ips, nil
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
