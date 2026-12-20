// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// incident is an incidentRecord for the unit tests.
func incident(id, kind string, vols ...string) *incidentRecord {
	return &incidentRecord{ID: id, Kind: kind, Volumes: vols, Pools: []string{"p"}, At: time.Unix(1, 0)}
}

func acked(in *incidentRecord) *incidentRecord {
	in.Acknowledged = &acknowledgement{At: time.Unix(2, 0), Note: "fence restored"}
	return in
}

// TestIncidentImplicates: a missing or shortened entry implicates the
// volumes of its obligations; a record-lost incident, and one of an
// obligation of no volume (adopted), every volume: before its pool is
// enumerated every volume of the pool, after it those the enumeration
// found.
func TestIncidentImplicates(t *testing.T) {
	named := incident("i1", IncidentMissing, "v1", "v2")
	for v, want := range map[string]bool{"v1": true, "v2": true, "v3": false, "": false} {
		if got := named.implicates("p", v); got != want {
			t.Errorf("a missing entry of v1, v2 implicates %q: %v, want %v", v, got, want)
		}
	}
	for _, in := range []*incidentRecord{incident("i2", IncidentRecordLost), incident("i3", IncidentShortened, "", "v1")} {
		if !in.allVolumes() {
			t.Fatalf("%s %v does not implicate every volume", in.Kind, in.Volumes)
		}
		if !in.implicates("p", "v9") || !in.implicates("q", "v9") {
			t.Errorf("%s: a volume of a pool not enumerated is not implicated", in.Kind)
		}
		changed, err := (&obligations{Incidents: []*incidentRecord{in}}).enumerateVolumes("p", func() ([]string, error) { return []string{"v5", "v6"}, nil })
		if err != nil || !changed {
			t.Fatal(changed, err)
		}
		if !in.implicates("p", "v5") || in.implicates("p", "v9") || !in.implicates("q", "v9") {
			t.Errorf("%s once p is enumerated: v5 %v, v9 of p %v, v9 of q %v; want true, false, true", in.Kind,
				in.implicates("p", "v5"), in.implicates("p", "v9"), in.implicates("q", "v9"))
		}
	}
	if named.allVolumes() {
		t.Error("a missing entry of named volumes implicates every volume")
	}
}

// TestEnumerateVolumesOncePerPool: a pool is listed once per incident on
// every volume, and never for the others; a pool with no volume is
// enumerated (empty), not listed again.
func TestEnumerateVolumesOncePerPool(t *testing.T) {
	o := &obligations{Incidents: []*incidentRecord{incident("i1", IncidentMissing, "v1"), incident("i2", IncidentRecordLost)}}
	calls := 0
	list := func() ([]string, error) { calls++; return []string{}, nil }
	for range 2 {
		if _, err := o.enumerateVolumes("p", list); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 || o.Incidents[0].Enumerated != nil {
		t.Fatalf("listed %d times, enumerated %v; want once, and only for the record-lost incident", calls, o.Incidents[0].Enumerated)
	}
	if o.Incidents[1].implicates("p", "v-new") {
		t.Error("a volume of an empty enumerated pool is implicated")
	}
	if _, err := o.enumerateVolumes("q", func() ([]string, error) { return nil, errors.New("boom") }); err == nil {
		t.Fatal("a failed listing passed")
	}
	if !o.Incidents[1].implicates("q", "v-any") {
		t.Error("a pool whose listing failed is not restricted whole")
	}
}

// TestFenceAcknowledgementIsNotAVolumeResolution: an acknowledged
// incident still restricts every volume it implicates; only a
// resolution of that volume, for that incident, lifts it.
func TestFenceAcknowledgementIsNotAVolumeResolution(t *testing.T) {
	o := &obligations{Incidents: []*incidentRecord{acked(incident("i1", IncidentMissing, "v1", "v2"))}}
	if err := volumeAdmissible(o, "p", "v1"); !errors.Is(err, errVolumeIntegrityUnresolved) || !errors.Is(err, errAccessRefused) ||
		!strings.Contains(err.Error(), ReasonVolumeIntegrityUnresolved) {
		t.Fatalf("new access to v1 after the fence acknowledgement: %v, want VolumeIntegrityUnresolved", err)
	}
	if err := volumeAdmissible(o, "p", "v3"); err != nil {
		t.Fatalf("new access to a volume no incident implicates: %v", err)
	}
	if fi := integrityOf(o, "p"); !fi.Healthy || !slices.Equal(fi.Unresolved, []string{"v1", "v2"}) {
		t.Fatalf("FenceIntegrity %+v, want Healthy with v1, v2 unresolved", fi)
	}
	if _, err := o.resolve("p", VolumeResolve{Incident: "i1", Volumes: []string{"v1"}, By: "ops", Note: "fsck clean"}, time.Unix(3, 0)); err != nil {
		t.Fatal(err)
	}
	if err := volumeAdmissible(o, "p", "v1"); err != nil {
		t.Fatalf("new access to v1 once resolved: %v", err)
	}
	if err := volumeAdmissible(o, "p", "v2"); !errors.Is(err, errVolumeIntegrityUnresolved) {
		t.Fatalf("new access to v2, not resolved: %v", err)
	}
}

// TestResolveVolumeIntegrityRules: refused for an incident not held,
// before the fence acknowledgement, for a volume the incident does not
// implicate (one another incident names), and again for a volume
// resolved already; recorded with who, when and the note.
func TestResolveVolumeIntegrityRules(t *testing.T) {
	open := incident("i1", IncidentMissing, "v1")
	other := acked(incident("i2", IncidentMissing, "v2"))
	lost := acked(incident("i3", IncidentRecordLost))
	lost.Enumerated = map[string][]string{"q": {"v7"}}
	o := &obligations{Incidents: []*incidentRecord{open, other, lost}}
	now := time.Unix(10, 0)
	for _, c := range []struct {
		name string
		res  VolumeResolve
	}{
		{"an unknown incident", VolumeResolve{Incident: "i9", Volumes: []string{"v1"}}},
		{"an incident whose fence is not acknowledged", VolumeResolve{Incident: "i1", Volumes: []string{"v1"}}},
		{"another incident's volume", VolumeResolve{Incident: "i2", Volumes: []string{"v1"}}},
		{"a volume no enumeration found", VolumeResolve{Incident: "i3", Volumes: []string{"v8"}}},
	} {
		c.res.By, c.res.Note = "ops", "checked"
		if _, err := o.resolve("p", c.res, now); !errors.Is(err, errResolve) {
			t.Errorf("a resolution of %s: %v, want it refused", c.name, err)
		}
	}
	if open.Resolutions != nil || other.Resolutions != nil {
		t.Fatal("a refused resolution was recorded")
	}
	got, err := o.resolve("p", VolumeResolve{Incident: "i3", Volumes: []string{"v7"}, By: "alice", Note: "restored from backup"}, now)
	if err != nil {
		t.Fatal(err)
	}
	want := VolumeResolution{Volume: "v7", Incident: "i3", At: now, By: "alice", Note: "restored from backup"}
	if len(got) != 1 || got[0] != want || lost.public().Resolved[0] != want {
		t.Fatalf("resolved %+v, recorded %+v; want %+v", got, lost.public().Resolved, want)
	}
	if _, err := o.resolve("p", VolumeResolve{Incident: "i3", Volumes: []string{"v7"}, By: "bob", Note: "again"}, now); !errors.Is(err, errResolve) {
		t.Fatalf("a second resolution: %v, want it refused", err)
	}
	open.Acknowledged = &acknowledgement{At: now}
	if _, err := o.resolve("p", VolumeResolve{Incident: "i1", Volumes: []string{"v1"}, By: "ops", Note: "checked"}, now); err != nil {
		t.Fatalf("a resolution once the fence is acknowledged: %v", err)
	}
}

// TestTrimKeepsUnresolvedIncidents: an acknowledged incident with a
// volume not resolved, or on every volume, is never trimmed from the
// record's history; a closed one is.
func TestTrimKeepsUnresolvedIncidents(t *testing.T) {
	o := &obligations{}
	unresolved := acked(incident("keep-unresolved", IncidentMissing, "v1"))
	lost := acked(incident("keep-lost", IncidentRecordLost))
	lost.Enumerated = map[string][]string{"p": {}}
	o.Incidents = append(o.Incidents, unresolved, lost)
	for i := range closedIncidentHistory + 5 {
		in := acked(incident("closed-"+strconv.Itoa(i), IncidentMissing, "v2"))
		in.Resolutions = map[string]*resolution{"v2": {By: "ops"}}
		o.Incidents = append(o.Incidents, in)
	}
	o.trimIncidents()
	if len(o.Incidents) != closedIncidentHistory+2 || o.Incidents[0] != unresolved || o.Incidents[1] != lost {
		t.Fatalf("kept %d incidents, first %s, %s", len(o.Incidents), o.Incidents[0].ID, o.Incidents[1].ID)
	}
}
