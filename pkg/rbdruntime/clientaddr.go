// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// The addresses of clients. Every credential comes with an address of its own, made
// up for it, which no interface has. Its clients state that address as theirs
// (krbd's ip=): the monitors give a client that states another one no map of the
// cluster (rbdconn.Caps). So one entry on the OSD blocklist, <address>:0/0, cuts off
// every client of the credential, also one that nobody ever saw, and no other: not
// those of another disk of the same host, nor of another holder of this one.
//
// The address is drawn at random, anew for each credential, also of the same
// binding, and is on the volume's record before the credential is answered. It
// follows from nothing, so it does not matter for it what else was ever lost: a
// serial, say, which starts again if a volume is deleted and made anew under its id.
//
// Who draws it is the same for central and for a cell that a volume is delegated to:
// a provider's process, under the lock of the volume's one record in Ceph. So a Fence
// finds there what a cell gave, though central never heard of it, and no address is
// on a volume's record twice: the source and the target of a live migration never
// share one. Nor is one drawn that has an entry on the cluster's fence record.
//
// Two disks in use may still get the same address, as nobody compares them. If one is
// cut off then, so is the other. With the 64 bits of the IPv6 range that does not
// happen. With the 28 of the IPv4 range it is rare (https://ceph.ectobase.dev/install/ceph/#monitors has the
// figures). Nobody writes who may not: the disk that is cut off by mistake gets I/O
// errors, and its next credential has another address.

// The ranges that addresses are drawn from. No host has one: 100::/64 is for
// discarded packets only (RFC 6666), and 240.0.0.0/4 is reserved (RFC 1112).
var (
	clientRange4 = netip.MustParsePrefix("240.0.0.0/4")
	clientRange6 = netip.MustParsePrefix("100::/64")
)

// clientEntry is the blocklist entry for every client that states ip.
func clientEntry(ip netip.Addr) string { return netip.AddrPortFrom(ip, 0).String() + "/0" }

// clientKey is its key (entryKey).
func clientKey(ip netip.Addr) string { return "addr " + clientEntry(ip) }

// ofClients reports whether e is such an entry.
func (e *fenceEntry) ofClients() bool { return !e.Range && strings.HasSuffix(e.Addr, ":0/0") }

// randomAddr draws an address in within.
func randomAddr(within netip.Prefix) netip.Addr {
	for {
		b := within.Masked().Addr().AsSlice()
		random := make([]byte, len(b))
		_, _ = rand.Read(random)
		for i := range b {
			// The bits of byte i that the prefix leaves free.
			free := byte(0xff >> min(max(within.Bits()-8*i, 0), 8))
			b[i] |= random[i] & free
		}
		ip, _ := netip.AddrFromSlice(b)
		// The first address may be the unspecified one or mean the network, and
		// the last one of the IPv4 range is the broadcast address.
		if ip != within.Masked().Addr() && ip != netip.AddrFrom4([4]byte{255, 255, 255, 255}) {
			return ip
		}
	}
}

// maxDraws is how often an address is drawn at most until one is free. With the
// smallest range allowed that is enough while less than nine in ten are taken.
const maxDraws = 200

// newAddress draws the address for a new credential of the volume of rec.
func (r *Runtime) newAddress(rec *record) (netip.Addr, error) {
	within, err := r.clientRange()
	if err != nil {
		return netip.Addr{}, err
	}
	o, err := r.readFenceRecord()
	if err != nil {
		return netip.Addr{}, err
	}
	for range maxDraws {
		if ip := randomAddr(within); !o.blocks(ip) && !rec.hasAddress(ip) {
			return ip, nil
		}
	}
	return netip.Addr{}, refuse(eristatus.ReasonProviderNotReady, "no address in %s is free for a client (%d tries): configure a larger range for all VolumePools of the cluster (--client-range)", within, maxDraws)
}

// blocks reports whether an entry on record, in effect or not, is for a client that
// states ip.
func (o *obligations) blocks(ip netip.Addr) bool {
	if o.Entries[clientKey(ip)] != nil {
		return true
	}
	for _, e := range o.Entries {
		if e.Range {
			if p, err := parseRange(e.Addr); err == nil && p.Contains(ip) {
				return true
			}
		}
	}
	return false
}

// hasAddress reports whether ip is, or was, of an attachment on record.
func (r *record) hasAddress(ip netip.Addr) bool {
	for _, a := range r.Attachments {
		if slices.Contains(a.Addresses, ip) || a.Binding != nil && a.Binding.Address == ip {
			return true
		}
	}
	return false
}

// mixedMonitors: a monitor compares the address that a client states with the one
// its caps name only if both are of the family of the connection. With monitors of
// both families no one address fits.
const mixedMonitors = "the Ceph cluster has monitors at IPv4 and at IPv6 addresses: the provider needs all of them in one address family, because the caps of a credential name one address"

// startClientRange checks at the provider's start that clients can have addresses.
// If only one that is configured is wrong, it fails. Else, as Fences and releases
// must go on, it only says so: new access is refused all the same.
func (r *Runtime) startClientRange() error {
	_, err := r.clientRange()
	if err == nil {
		return nil
	}
	if ids, verr := r.volumeIDs(); verr == nil && len(ids) == 0 {
		return err
	}
	r.log.Error("no host gets new access", "error", err)
	return nil
}

// rangeCheck is the last range that was found good, and when.
type rangeCheck struct {
	mu     sync.Mutex
	within netip.Prefix
	at     time.Time
}

// rangeCheckAge is how long a range counts as good: the check reads three maps of
// the cluster.
const rangeCheckAge = 10 * time.Minute

// clientRange is the range that addresses are drawn from, checked.
func (r *Runtime) clientRange() (netip.Prefix, error) {
	within, err := r.cluster.clientRange()
	if err != nil {
		return netip.Prefix{}, err
	}
	c := &r.rangeCheck
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.within == within && time.Since(c.at) < rangeCheckAge {
		return within, nil
	}
	if err := r.cluster.checkClientRange(within); err != nil {
		return netip.Prefix{}, err
	}
	c.within, c.at = within, time.Now()
	return within, nil
}

// clientRange is the range that addresses are drawn from: of the monitors' address
// family, read anew each time, as monitors come and go. It is PROVIDER_NOT_READY if
// clients cannot have any.
func (c *cluster) clientRange() (netip.Prefix, error) {
	st, err := c.quorumStatus()
	if err != nil {
		return netip.Prefix{}, err
	}
	return c.clientRangeOf(st)
}

func (c *cluster) clientRangeOf(st *quorumStatus) (netip.Prefix, error) {
	v4, err := monitorFamily(st.Monmap)
	if err != nil {
		return netip.Prefix{}, refuse(eristatus.ReasonProviderNotReady, "%v", err)
	}
	within := clientRange6
	if v4 {
		within = clientRange4
	}
	if own := c.cfg.ClientRange; own.IsValid() {
		if own.Addr().Is4() != v4 {
			return netip.Prefix{}, refuse(eristatus.ReasonProviderNotReady, "the range of the clients' addresses %s is not of the address family of the Ceph monitors", own)
		}
		within = own
	}
	return within, nil
}

// checkClientRange fails if something real has an address in within: the provider's
// host, a daemon of the cluster, or a storage network. That is PROVIDER_NOT_READY.
func (c *cluster) checkClientRange(within netip.Prefix) error {
	const other = "configure another range for all VolumePools of the cluster (--client-range)"
	for _, p := range c.cfg.StorageCIDRs {
		if p.Overlaps(within) {
			return refuse(eristatus.ReasonProviderNotReady, "the storage network %s overlaps %s, the range of the clients' addresses, which no host may have: %s", p, within, other)
		}
	}
	real, err := c.realIPs()
	if err != nil {
		return err
	}
	for _, ip := range real {
		if within.Contains(ip) {
			return refuse(eristatus.ReasonProviderNotReady, "%s, of the provider's host or a Ceph daemon, is in %s, the range of the clients' addresses, which no host may have: %s", ip, within, other)
		}
	}
	return nil
}

// monitorFamily reads the monitors' address family from a decoded monmap.
func monitorFamily(monmap json.RawMessage) (v4 bool, err error) {
	var v any
	if err := json.Unmarshal(monmap, &v); err != nil {
		return false, fmt.Errorf("decoding the monmap: %w", err)
	}
	var four, six bool
	for _, a := range addrvecs(v) {
		ip, err := addrIP(a)
		if err != nil {
			return false, fmt.Errorf("an address in the monmap, %q: %w", a, err)
		}
		four, six = four || ip.Is4(), six || ip.Is6()
	}
	switch {
	case four && six:
		return false, errors.New(mixedMonitors)
	case !four && !six:
		return false, errors.New("the monmap names no address")
	}
	return four, nil
}
