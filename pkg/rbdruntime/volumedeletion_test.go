// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
)

// TestImageGone: an image is permanently gone only when no object of it
// is listed (header, object map, data, even a snapshot's clone) and the
// trash holds no entry of it; with no image id recorded and the volume
// made again, nothing is verified; while the volume has no record, no
// image may be left at all.
func TestImageGone(t *testing.T) {
	const id = "1a2b3c"
	for _, c := range []struct {
		name    string
		objects []string
		trash   []string
		ids     []string
		all     bool
		want    bool
	}{
		{"nothing listed", nil, nil, []string{id}, false, true},
		{"another image's objects only", []string{"rbd_header.ffff", "rbd_data.ffff.0000000000000000", "rbd_id.disk", "rbd_directory"}, nil, []string{id}, false, true},
		{"its header", []string{"rbd_header." + id}, nil, []string{id}, false, false},
		{"its object map", []string{"rbd_object_map." + id + ".0000000000000004"}, nil, []string{id}, false, false},
		{"a data object or clone", []string{"rbd_data." + id + ".0000000000000003"}, nil, []string{id}, false, false},
		{"in the trash", nil, []string{id}, []string{id}, false, false},
		{"no id recorded, volume made again", nil, nil, nil, false, false},
		{"no record: empty namespace", []string{"rbd_directory", "rbd_trash"}, nil, nil, true, true},
		{"no record: any header", []string{"rbd_header.ffff"}, nil, []string{id}, true, false},
		{"no record: an id object", []string{"rbd_id.disk"}, nil, nil, true, false},
		{"no record: any data", []string{"rbd_data.ffff.0000000000000000"}, nil, nil, true, false},
		{"no record: any trash entry", nil, []string{"ffff"}, []string{id}, true, false},
	} {
		ok, check := imageGone(c.objects, c.trash, c.ids, c.all)
		if ok != c.want || check == "" {
			t.Errorf("%s: %v (%s), want %v", c.name, ok, check, c.want)
		}
	}
}

// restrictedRecord is a record with one fence entry of volume v of pool
// p, and an open incident of it.
func restrictedRecord() *obligations {
	o := &obligations{Seq: 1, Entries: map[string]*fenceEntry{
		"range 192.0.2.1/32": {Range: true, Addr: "192.0.2.1/32", Installed: true, Refs: map[string]*fenceRef{
			"1-aa": {ID: "1-aa", Seq: 1, Pool: "p", Volume: "v", Holder: "host/192.0.2.1", Reason: "HostLost", UpTo: 1},
		}},
	}}
	o.open("range 192.0.2.1/32", o.Entries["range 192.0.2.1/32"], IncidentMissing, nil, time.Unix(1, 0))
	return o
}

// TestNoteDeletionOnlyOfARestrictedVolume: a deletion is recorded only
// for a volume an incident restricts in that pool; a repeat changes
// nothing; another image id extends it.
func TestNoteDeletionOnlyOfARestrictedVolume(t *testing.T) {
	o := restrictedRecord()
	now := time.Unix(5, 0)
	if o.noteDeletion("p", "w", "img", now) || o.noteDeletion("q", "v", "img", now) {
		t.Fatal("a deletion of an unrestricted volume, or of v in another pool, was recorded")
	}
	if !o.noteDeletion("p", "v", "img1", now) || o.noteDeletion("p", "v", "img1", now) || o.noteDeletion("p", "v", "", now) {
		t.Fatal("the first deletion was not recorded, or a repeat changed the record")
	}
	if !o.noteDeletion("p", "v", "img2", now) {
		t.Fatal("another image id was not added")
	}
	if d := o.deletionOf("p", "v"); d == nil || !slices.Equal(d.ImageIDs, []string{"img1", "img2"}) || d.UpTo != o.IncidentSeq || d.Verified != nil {
		t.Fatalf("deletion %+v", d)
	}
}

// TestRetireTouchesOnlyTheRestriction: retiring a deleted volume's
// restriction leaves the incident's fence part open, the pool's
// FenceIntegrityHealthy False and every fence obligation as it was; it
// records the disposition Deleted with its evidence, not a resolution;
// a resolution of the retired volume is refused.
func TestRetireTouchesOnlyTheRestriction(t *testing.T) {
	o := restrictedRecord()
	o.noteDeletion("p", "v", "img1", time.Unix(5, 0))
	entries, _ := json.Marshal(o.Entries)
	in := o.Incidents[0]
	ids := o.retire(o.deletionOf("p", "v"), false, "the check", time.Unix(6, 0))
	if !slices.Equal(ids, []string{in.ID}) {
		t.Fatalf("retired %v", ids)
	}
	after, _ := json.Marshal(o.Entries)
	if string(after) != string(entries) {
		t.Fatalf("the obligations changed: %s, was %s", after, entries)
	}
	if in.Acknowledged != nil || in.Resolutions != nil || len(o.Incidents) != 1 {
		t.Fatalf("the incident changed beyond its restriction: %+v", in)
	}
	if fi := integrityOf(o, "p"); fi.Healthy || len(fi.Unresolved) != 0 {
		t.Fatalf("FenceIntegrity %+v, want False with nothing unresolved", fi)
	}
	if err := volumeAdmissible(o, "p", "v"); err != nil {
		t.Fatalf("new access to the retired volume: %v", err)
	}
	del := in.public().Deleted
	if len(del) != 1 || del[0].Volume != "v" || !slices.Equal(del[0].ImageIDs, []string{"img1"}) || del[0].Check != "the check" || !del[0].At.Equal(time.Unix(6, 0)) {
		t.Fatalf("the disposition %+v", del)
	}
	in.Acknowledged = &acknowledgement{At: time.Unix(7, 0)}
	if _, err := o.resolve("p", VolumeResolve{Incident: in.ID, Volumes: []string{"v"}, By: "ops", Note: "n"}, time.Unix(8, 0)); !errors.Is(err, errResolve) {
		t.Fatalf("a resolution of a retired volume: %v, want it refused", err)
	}
	if d := o.deletionOf("p", "v"); d == nil || d.Verified == nil {
		t.Fatalf("the verified deletion is not kept as a tombstone: %+v", d)
	}
}

// TestRetireOfAVolumeMadeAgain: once a volume of the same id exists, a
// deletion retires only the incidents opened before it was recorded,
// never a later one (it may concern the new image), and goes; while no
// volume of the id exists, it retires every incident restricting it.
func TestRetireOfAVolumeMadeAgain(t *testing.T) {
	for _, exists := range []bool{true, false} {
		o := restrictedRecord()
		o.noteDeletion("p", "v", "img1", time.Unix(5, 0))
		key := "range 192.0.2.1/32"
		o.open(key, o.Entries[key], IncidentMissing, nil, time.Unix(9, 0))
		first, later := o.Incidents[0], o.Incidents[1]
		ids := o.retire(o.deletionOf("p", "v"), exists, "check", time.Unix(10, 0))
		if exists {
			if !slices.Equal(ids, []string{first.ID}) || !later.restricts("p", "v") || o.deletionOf("p", "v") != nil {
				t.Fatalf("volume made again: retired %v, later restricts %v, deletion %+v", ids, later.restricts("p", "v"), o.deletionOf("p", "v"))
			}
		} else if len(ids) != 2 || later.restricts("p", "v") {
			t.Fatalf("no volume: retired %v, want both", ids)
		}
	}
}

// TestTrimCountsARetiredVolumeClosed: an acknowledged incident whose
// only volume is retired is closed.
func TestTrimCountsARetiredVolumeClosed(t *testing.T) {
	in := acked(incident("i1", IncidentMissing, "v1"))
	if in.closed() {
		t.Fatal("closed while v1 is restricted")
	}
	in.Retired = map[string]*retirement{"v1": {Check: "c"}}
	if !in.closed() {
		t.Fatal("not closed once v1 is retired")
	}
}
