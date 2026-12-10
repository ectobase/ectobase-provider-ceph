// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// blocklistMargin is added to the bound the cluster's options give a
// revoked client (blocklistExpiry): the OSDs fetch rotating keys
// periodically, and clocks drift.
const blocklistMargin = 30 * time.Minute

// expiryCacheTTL is how long a blocklistExpiry read from the cluster is
// reused: revocations are frequent (every Unpublish), its options rarely
// change.
const expiryCacheTTL = time.Minute

// blocklistExpiry is how long a blocklist entry must last, and what it was
// derived from.
type blocklistExpiry struct {
	// Expire is max(Floor, IdleTimeout + 2×TicketTTL + blocklistMargin).
	Expire time.Duration
	// IdleTimeout is the OSDs' ms_connection_idle_timeout; TicketTTL the
	// monitors' auth_service_ticket_ttl; Floor Config.BlocklistDuration.
	IdleTimeout, TicketTTL, Floor time.Duration
}

// deriveBlocklistExpiry returns how long a revoked client, or a lost
// host's address, must stay on the OSD blocklist for the client to be
// unable to reach an OSD once its entry expires:
//   - its service tickets: an OSD accepts one as long as the rotating
//     secret that sealed it is current or previous, up to twice
//     auth_service_ticket_ttl after its issue (it does not check the
//     ticket's own expiry), so the client can open new OSD connections
//     for 2×ttl after the Fence;
//   - its open OSD connections: they were authorized when opened, and the
//     user's deletion does not end them; an OSD closes one idle for
//     ms_connection_idle_timeout. One opened just before the tickets
//     expire lasts that long after, at least; a blocklisted client's
//     operations fail, so it goes idle.
//
// Hence idle + 2×ttl, plus blocklistMargin; never less than floor. An idle
// timeout of 0 (connections never close for idleness) leaves no bound: the
// floor rules, and Fence logs it.
func deriveBlocklistExpiry(idle, ttl, floor time.Duration) blocklistExpiry {
	e := blocklistExpiry{IdleTimeout: idle, TicketTTL: ttl, Floor: floor}
	e.Expire = max(floor, idle+2*ttl+blocklistMargin)
	return e
}

// readBlocklistExpiry reads ms_connection_idle_timeout as the OSDs have it
// and auth_service_ticket_ttl as the monitors have it from the cluster's
// configuration database (mon runs a monitor command), and derives the
// expiry. Each option is the largest of its value for the daemon type
// (config get, which falls back to global and the default) and of every
// value set for that type's daemons or globally (config dump: osd.3 or a
// masked osd section may differ). A value set only in a daemon's local
// ceph.conf is not seen: set it in the configuration database, or raise
// the floor.
func readBlocklistExpiry(mon func(map[string]any) ([]byte, error), floor time.Duration) (blocklistExpiry, error) {
	dump, err := mon(map[string]any{"prefix": "config dump", "format": "json"})
	if err != nil {
		return blocklistExpiry{}, err
	}
	var entries []struct {
		Section string `json:"section"`
		Name    string `json:"name"`
		Value   string `json:"value"`
	}
	if err := json.Unmarshal(dump, &entries); err != nil {
		return blocklistExpiry{}, fmt.Errorf("decoding config dump: %w", err)
	}
	option := func(who, name string) (time.Duration, error) {
		out, err := mon(map[string]any{"prefix": "config get", "who": who, "key": name})
		if err != nil {
			return 0, err
		}
		v, err := seconds(string(out))
		if err != nil {
			return 0, fmt.Errorf("%s of %s: %w", name, who, err)
		}
		for _, e := range entries {
			if e.Name != name || (e.Section != "global" && e.Section != who && !strings.HasPrefix(e.Section, who+".")) {
				continue
			}
			s, err := seconds(e.Value)
			if err != nil {
				return 0, fmt.Errorf("%s of %s: %w", name, e.Section, err)
			}
			v = max(v, s)
		}
		return v, nil
	}
	idle, err := option("osd", "ms_connection_idle_timeout")
	if err != nil {
		return blocklistExpiry{}, err
	}
	ttl, err := option("mon", "auth_service_ticket_ttl")
	if err != nil {
		return blocklistExpiry{}, err
	}
	return deriveBlocklistExpiry(idle, ttl, floor), nil
}

// seconds parses an option's value in seconds ("900", "3600.000000").
func seconds(v string) (time.Duration, error) {
	f, err := strconv.ParseFloat(strings.Trim(strings.TrimSpace(v), `"`), 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("not a number of seconds: %q", v)
	}
	return time.Duration(f * float64(time.Second)), nil
}

// blocklistExpiry returns the expiry of the blocklist entries the
// provider adds, read from the cluster (readBlocklistExpiry) at most every
// expiryCacheTTL. When the cluster cannot be read, the last value read
// serves, however old; without one, it fails.
func (c *cluster) blocklistExpiry() (blocklistExpiry, error) {
	c.expiryMu.Lock()
	defer c.expiryMu.Unlock()
	if !c.expiryAt.IsZero() && time.Since(c.expiryAt) < expiryCacheTTL {
		return c.expiry, nil
	}
	e, err := readBlocklistExpiry(c.mon, c.cfg.BlocklistDuration)
	if err != nil {
		if c.expiryAt.IsZero() {
			return blocklistExpiry{}, fmt.Errorf("reading the blocklist expiry's options: %w", err)
		}
		c.log.Warn("reading the blocklist expiry's options failed; using the last value read", "expire", c.expiry.Expire, "readAt", c.expiryAt, "error", err)
		return c.expiry, nil
	}
	if e != c.expiry {
		c.log.Info("blocklist expiry", "expire", e.Expire, "ms_connection_idle_timeout", e.IdleTimeout, "auth_service_ticket_ttl", e.TicketTTL, "floor", e.Floor)
		if e.IdleTimeout == 0 {
			c.log.Warn("ms_connection_idle_timeout is 0: an OSD connection a revoked client opened never closes for idleness, and no blocklist expiry bounds it")
		}
	}
	c.expiry, c.expiryAt = e, time.Now()
	return e, nil
}
