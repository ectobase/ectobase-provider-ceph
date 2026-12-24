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
	"syscall"
	"time"
)

// fenceHosts cuts off every Ceph client at a lost host's addresses (the
// FenceRequest's host_addresses: core sets them when it knows the host to
// be lost, whatever the reason, Manual too; only the addresses count here,
// never the reason): each address becomes an OSD blocklist range of
// that one IP (a /32 or /128), a fence obligation of batch b, until 2106.
// That catches a client Fence cannot see by its entity: one of the
// host that had no monitor session, watch or lock at the Fence, but whose
// tickets still work once it is back (spec §10).
//
// An address hostRanges refuses (a range wider than one address, the
// provider host's or a Ceph daemon's, one outside Config.StorageCIDRs), or that
// Ceph refuses, is returned with why, and the others are still blocklisted: it
// fails a Fence that needs the host's exclusion (hostexclusion.go). A repeated
// Fence records its obligation once (per volume, reason, up_to and
// address) and adds the range again, which leaves a listed one as it is. Unfence removes none: the host is lost, and only
// an operator's release on evidence (ReleaseFence) removes them. Several
// volumes' Fences share one range: each is an obligation of its own, and
// the range goes with the last. It returns the ranges it blocklisted, too.
//
// known are the fenced holders' clients (knownClients), blocklisted with the ranges.
func (r *Runtime) fenceHosts(b *fenceBatch, addrs []string, known []exclusion) ([]string, []refusal, error) {
	if len(addrs) == 0 {
		return nil, nil, errors.Join(b.addAll(known)...)
	}
	id := b.volume
	protected, err := r.cluster.protectedIPs()
	if err != nil {
		return nil, nil, err
	}
	ranges, refused := hostRanges(addrs, hostGuard{protected: protected, storage: r.cfg.StorageCIDRs})
	for _, ref := range refused {
		r.log.Error("not blocklisting a lost host's address", "volume", id, "addr", ref.addr, "why", ref.why)
	}
	all := make([]exclusion, 0, len(ranges)+len(known))
	for _, cidr := range ranges {
		r.log.Info("blocklisting a lost host's address", "volume", id, "range", cidr)
		all = append(all, exclusion{hostHolder(netip.MustParsePrefix(cidr).Addr()), true, cidr})
	}
	errs := b.addAll(append(all, known...))
	if err := errors.Join(errs[len(ranges):]...); err != nil {
		return nil, nil, err
	}
	done, skipped, err := blocklistHostRanges(ranges, func(cidr string) error { return errs[slices.Index(ranges, cidr)] })
	for _, s := range skipped {
		r.log.Error("not blocklisting a lost host's address: Ceph refused it", "volume", id, "range", s.addr, "why", s.why)
	}
	if err != nil {
		return nil, nil, err
	}
	if err := r.cluster.blocklisted(len(done)); err != nil {
		return nil, nil, err
	}
	return done, slices.Concat(refused, skipped), nil
}

// blocklistHostRanges blocklists each range with add, and returns those it
// blocklisted and those it skipped. A range the monitors refuse as invalid
// (EINVAL: one they cannot parse, though Go did) is skipped: no retry can
// blocklist it, and failing would block the recovery for good. Any other
// error (a monitor unreachable, a timeout) fails, and the Fence is retried.
func blocklistHostRanges(ranges []string, add func(cidr string) error) ([]string, []refusal, error) {
	var done []string
	var skipped []refusal
	for _, cidr := range ranges {
		err := add(cidr)
		switch {
		case errno(err) == int(syscall.EINVAL):
			skipped = append(skipped, refusal{cidr, err.Error()})
		case err != nil:
			return done, skipped, err
		default:
			done = append(done, cidr)
		}
	}
	return done, skipped, nil
}

// refusal is a host address Fence does not blocklist, and why.
type refusal struct{ addr, why string }

// hostGuard is what a lost host's address must pass to be fenced.
type hostGuard struct {
	// protected are IPs never fenced: the provider host's and the
	// cluster daemons' (protectedIPs).
	protected []netip.Addr
	// storage, when set, are the only networks an address may be in
	// (Config.StorageCIDRs).
	storage []netip.Prefix
}

// hostRanges returns the blocklist range of each address that passes g,
// once each and in order: a plain IP (or a /32 or /128, which is one) as a
// /32 or /128, an IPv4-mapped one as IPv4. It refuses the others: an
// address that does not parse, a range wider than one address (core sends
// single IPs; a wider one would cut off the healthy hosts in it), an
// unspecified, multicast or zoned address, one of g.protected, or one
// outside every g.storage network.
func hostRanges(addrs []string, g hostGuard) ([]string, []refusal) {
	var ranges []string
	var refused []refusal
	seen := map[netip.Addr]bool{}
	for _, a := range addrs {
		ip, err := hostIP(a)
		if err == nil {
			err = g.check(ip)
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

// hostIP parses a lost host's address: a plain IP, or a /32 or /128
// prefix. An IPv4-mapped IPv6 address is its IPv4 address.
func hostIP(a string) (netip.Addr, error) {
	var ip netip.Addr
	if strings.Contains(a, "/") {
		p, err := netip.ParsePrefix(a)
		if err != nil {
			return netip.Addr{}, fmt.Errorf("not an IP: %w", err)
		}
		if p.Bits() != p.Addr().BitLen() {
			return netip.Addr{}, fmt.Errorf("a range wider than one address (/%d): only single IPs are fenced", p.Bits())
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

// check refuses ip if it is protected or outside the storage networks.
func (g hostGuard) check(ip netip.Addr) error {
	if slices.Contains(g.protected, ip) {
		return fmt.Errorf("%s is the provider host's or a Ceph daemon's", ip)
	}
	if len(g.storage) > 0 && !slices.ContainsFunc(g.storage, func(p netip.Prefix) bool { return p.Contains(ip) }) {
		return fmt.Errorf("%s is outside the storage networks %v", ip, g.storage)
	}
	return nil
}

// protectedIPs are the IPs never fenced: every address of the provider's
// host (each interface's, and its connection's as the cluster sees it,
// which NAT may make another) and every address of the cluster's daemons
// (clusterIPs): fencing one would cut off the provider, or the Ceph
// clients a daemon's host runs (the mgr's modules, say). An error fails
// the Fence: it can prove no address safe.
func (c *cluster) protectedIPs() ([]netip.Addr, error) {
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
