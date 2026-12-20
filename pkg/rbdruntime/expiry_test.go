// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestDeriveBlocklistExpiry(t *testing.T) {
	const floor = 2*time.Hour + 30*time.Minute
	for _, c := range []struct {
		idle, ttl, want time.Duration
	}{
		// Ceph's defaults: 15 min + 2 × 1 h + 30 min.
		{15 * time.Minute, time.Hour, 2*time.Hour + 45*time.Minute},
		// A short ttl: the floor.
		{15 * time.Minute, time.Minute, floor},
		// Long ones: what the review saw (writes 6 × the ttl after the
		// Fence) is covered when the idle timeout is the larger part.
		{2 * time.Hour, time.Hour, 4*time.Hour + 30*time.Minute},
		{15 * time.Minute, 3 * time.Hour, 6*time.Hour + 45*time.Minute},
		// No idle timeout: the ticket bound and the floor.
		{0, 2 * time.Hour, 4*time.Hour + 30*time.Minute},
	} {
		e := deriveBlocklistExpiry(c.idle, c.ttl, floor)
		if e.Expire != c.want || e.IdleTimeout != c.idle || e.TicketTTL != c.ttl || e.Floor != floor {
			t.Errorf("deriveBlocklistExpiry(%v, %v) = %+v, want an expiry of %v", c.idle, c.ttl, e, c.want)
		}
	}
}

// fakeConfig answers config get and config dump as the monitors do: get
// prints the bare value, dump a JSON array of the values set.
type fakeConfig struct {
	get  map[string]string // "who/key" → value
	dump string
	err  error
}

func (f fakeConfig) mon(cmd map[string]any) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	switch cmd["prefix"] {
	case "config dump":
		return []byte(f.dump), nil
	case "config get":
		v, ok := f.get[fmt.Sprintf("%s/%s", cmd["who"], cmd["key"])]
		if !ok {
			return nil, fmt.Errorf("config get %v %v: not faked", cmd["who"], cmd["key"])
		}
		return []byte(v), nil
	}
	return nil, fmt.Errorf("unexpected command %v", cmd)
}

// TestReadBlocklistExpiry: the options are read for the daemons that
// enforce them (the OSDs' idle timeout, the monitors' ticket ttl), the
// largest of the type's value and every value set for one of its daemons
// or globally.
func TestReadBlocklistExpiry(t *testing.T) {
	defaults := map[string]string{"osd/ms_connection_idle_timeout": "900\n", "mon/auth_service_ticket_ttl": "3600.000000\n"}
	for _, c := range []struct {
		name            string
		dump            string
		idle, ttl, want time.Duration
	}{
		{"defaults", `[]`, 15 * time.Minute, time.Hour, 2*time.Hour + 45*time.Minute},
		{"one OSD's longer idle timeout", `[{"section":"osd.3","name":"ms_connection_idle_timeout","value":"3600"},{"section":"osd","mask":"host:a","name":"ms_connection_idle_timeout","value":"1200"}]`,
			time.Hour, time.Hour, 3*time.Hour + 30*time.Minute},
		{"a global ttl", `[{"section":"global","name":"auth_service_ticket_ttl","value":"7200"}]`,
			15 * time.Minute, 2 * time.Hour, 4*time.Hour + 45*time.Minute},
		{"one monitor's ttl", `[{"section":"mon.b","name":"auth_service_ticket_ttl","value":"5400.5"}]`,
			15 * time.Minute, 5400500 * time.Millisecond, 15*time.Minute + 10801*time.Second + 30*time.Minute},
		{"clients' and other daemons' values do not count", `[{"section":"client","name":"ms_connection_idle_timeout","value":"99999"},{"section":"osd","name":"auth_service_ticket_ttl","value":"99999"},{"section":"osdx","name":"ms_connection_idle_timeout","value":"99999"}]`,
			15 * time.Minute, time.Hour, 2*time.Hour + 45*time.Minute},
	} {
		t.Run(c.name, func(t *testing.T) {
			e, err := readBlocklistExpiry(fakeConfig{get: defaults, dump: c.dump}.mon, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			if e.IdleTimeout != c.idle || e.TicketTTL != c.ttl || e.Expire != c.want {
				t.Errorf("expiry %+v, want idle %v, ttl %v, expire %v", e, c.idle, c.ttl, c.want)
			}
		})
	}
	if _, err := readBlocklistExpiry(fakeConfig{err: errors.New("mon down")}.mon, time.Hour); err == nil {
		t.Error("an unreachable cluster gave an expiry")
	}
	bad := map[string]string{"osd/ms_connection_idle_timeout": "soon", "mon/auth_service_ticket_ttl": "3600"}
	if _, err := readBlocklistExpiry(fakeConfig{get: bad, dump: `[]`}.mon, time.Hour); err == nil {
		t.Error("an unparsable option gave an expiry")
	}
	if _, err := readBlocklistExpiry(fakeConfig{get: defaults, dump: `[{"section":"osd","name":"ms_connection_idle_timeout","value":"-1"}]`}.mon, time.Hour); err == nil {
		t.Error("a negative option gave an expiry")
	}
}

// TestBlocklistExpiryFromTheCluster reads the options from the test
// cluster: Ceph's defaults, then an OSD's idle timeout raised for one OSD
// (osd.0) and the monitors' ticket ttl. Only an import's users are
// blocklisted for it: a Fence's entries last until 2106
// (TestFenceEntriesLastUntil2106).
func TestBlocklistExpiryFromTheCluster(t *testing.T) {
	c, _ := testStore(t)
	e, err := readBlocklistExpiry(c.mon, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if e.IdleTimeout != 15*time.Minute || e.TicketTTL != time.Hour || e.Expire != 2*time.Hour+45*time.Minute {
		t.Fatalf("with Ceph's defaults: %+v", e)
	}

	setConfig(t, "osd.0", "ms_connection_idle_timeout", "7200")
	setConfig(t, "mon", "auth_service_ticket_ttl", "5400")
	want := 2*time.Hour + 2*90*time.Minute + 30*time.Minute
	if e, err = readBlocklistExpiry(c.mon, time.Second); err != nil {
		t.Fatal(err)
	}
	if e.IdleTimeout != 2*time.Hour || e.TicketTTL != 90*time.Minute || e.Expire != want {
		t.Fatalf("with osd.0's idle timeout 2 h and a ttl of 90 min: %+v, want an expiry of %v", e, want)
	}
}
