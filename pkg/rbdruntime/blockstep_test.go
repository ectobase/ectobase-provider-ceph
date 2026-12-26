// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"strings"
	"testing"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// TestBlockStep does one step of nix/vmtest/block-ends.py (make test-vm-block-ends) with
// the provider's own code, and prints what it found as JSON after "SAID ". STEP names it:
//   - volume: a new volume, with an attachment that is bound to the host at HOST
//   - fence: the Fence of volume VOL
//   - pass: one pass of the block's own end. With LIE=secrets it is told that the secrets
//     have turned over, and with LIE=connections that BLIND has no connection.
//   - connections: who has a connection, by OSD
func TestBlockStep(t *testing.T) {
	step := os.Getenv("STEP")
	if step == "" {
		t.Skip("STEP is not set: this is a step of make test-vm-block-ends")
	}
	cfg := testConfig(t)
	cfg.ClientRange = netip.Prefix{}
	cfg.KeepFenceBlocks = true // so the only pass is the step's own
	cfg.Log = slog.New(slog.NewTextHandler(os.Stdout, nil))
	rt := newRuntimeWith(t, cfg)
	var said any
	switch step {
	case "volume":
		id := newVolumeID(t)
		if _, err := rt.CreateVolume(t.Context(), createReq(id, 64<<20, nil)); err != nil {
			t.Fatal(err)
		}
		// The steps after this one go on with it: nothing ends the delegation here.
		if _, err := rt.Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: id, Delegation: delegationOf(id)}); err != nil {
			t.Fatal(err)
		}
		pub := publishReq(id, 11, active)
		if _, err := rt.Publish(t.Context(), pub); err != nil {
			t.Fatal(err)
		}
		req := bindReq(pub)
		req.Addresses = []string{os.Getenv("HOST")}
		user, rest, _ := strings.Cut(authorize(t, rt, req), ":")
		_, ip, _ := strings.Cut(rest, ":")
		said = map[string]string{"ns": id, "user": user, "ip": ip, "image": ImageName}
	case "fence":
		if _, err := rt.Fence(t.Context(), fenceReq(os.Getenv("VOL"), 11, "HostLost")); err != nil {
			t.Fatal(err)
		}
	case "pass":
		honest := rt.ender.ceph
		if about := os.Getenv("LIE"); about != "" {
			rt.ender.ceph = liar{honest, about, os.Getenv("BLIND")}
		}
		held, err := rt.endBlocks(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		st, serr := honest.ticketState()
		o, err := rt.readFenceRecord()
		if err != nil {
			t.Fatal(err)
		}
		ends := map[string]string{}
		for _, e := range o.Entries {
			for _, ref := range e.Refs {
				ends[ref.Volume] = ref.ends(e, st, serr)
			}
		}
		said = map[string]any{"held": held, "ends": ends}
	case "connections":
		c := rt.ender.ceph
		prefix, err := c.askers()
		if err != nil {
			t.Fatal(err)
		}
		entity := prefix + newCookie()
		defer func() { _ = c.deleteUser(entity) }()
		a, err := c.makeAsker(entity)
		if err != nil {
			t.Fatal(err)
		}
		defer a.close()
		osds, err := c.osds()
		if err != nil {
			t.Fatal(err)
		}
		by := map[int]map[string]bool{}
		for _, osd := range osds {
			if by[osd], err = a.connections(osd); err != nil {
				t.Fatal(err)
			}
		}
		said = by
	default:
		t.Fatalf("no step %q", step)
	}
	b, err := json.Marshal(said)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("SAID %s\n", b)
}

// liar tells a pass what is not so, about the secrets or about the connections of the
// entity blind. The controls of the VM test show the harm that comes of it.
type liar struct {
	ticketCeph
	about, blind string
}

func (l liar) ticketState() (*ticketState, error) {
	st, err := l.ticketCeph.ticketState()
	if err == nil && l.about == "secrets" {
		st.lowest, st.highest = st.lowest+10, st.highest+10
	}
	return st, err
}

func (l liar) makeAsker(entity string) (asker, error) {
	a, err := l.ticketCeph.makeAsker(entity)
	if err == nil && l.about == "connections" {
		a = blindAsker{a, l.blind}
	}
	return a, err
}

type blindAsker struct {
	asker
	to string
}

func (b blindAsker) connections(osd int) (map[string]bool, error) {
	seen, err := b.asker.connections(osd)
	delete(seen, b.to)
	return seen, err
}
