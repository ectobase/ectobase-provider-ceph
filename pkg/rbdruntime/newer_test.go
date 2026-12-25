// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"encoding/json"
	"testing"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// TestANewerProvidersStateIsLeftAlone: several providers serve one pool, and one of
// them may be older. It does nothing to a volume whose subject state is newer than it
// reads, also in the calls that do not judge that state: saving the record would drop
// what it does not know.
func TestANewerProvidersStateIsLeftAlone(t *testing.T) {
	rt := newRuntimeWith(t, delegating(t))
	id, d := newDelegated(t, rt, "cell-"+randHex(4))
	cellHolder(t, rt, id, d, 11, testHostAddr)
	// A release that left the reaper something to do.
	changeRecord(t, rt, id, func(rec *record) {
		rec.Attachments[newAttachmentID()] = &attachment{Epoch: 1, Mode: subject.Active, Released: true, UsersLeft: true}
	})
	was := rawRecord(t, rt, id)
	put := func(b []byte) {
		ns, oid := recordRef(id)
		ioctx, err := rt.cluster.ioctx(ns)
		if err != nil {
			t.Fatal(err)
		}
		defer ioctx.Destroy()
		if err := ioctx.WriteFull(oid, b); err != nil {
			t.Fatal(err)
		}
	}
	var rec map[string]any
	if err := json.Unmarshal(was, &rec); err != nil {
		t.Fatal(err)
	}
	state := rec["tracker"].(map[string]any)
	state["version"], state["unknown"] = subject.SubjectStateVersion+1, "of a newer provider"
	newer, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	put(newer)
	t.Cleanup(func() { put(was) })

	end := openIncident(rt)(t, "Volume", id, nil) // for revokeUnused
	defer end()
	for what, call := range map[string]func() error{
		"ExpandVolume": func() error {
			_, err := rt.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: 1 << 30})
			return err
		},
		"the reaper":                           func() error { return rt.tidyVolume(t.Context(), id) },
		"the withdrawal of unused credentials": func() error { return rt.revokeUnused(t.Context()) },
	} {
		if err := call(); err == nil {
			t.Errorf("%s passed", what)
		}
		if !bytes.Equal(rawRecord(t, rt, id), newer) {
			t.Errorf("%s changed the record", what)
			put(newer)
		}
	}
}
