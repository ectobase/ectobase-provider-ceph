// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/ectobase/ectobase/eri/subject"
)

func TestNodeStateRoundTrip(t *testing.T) {
	dir := shortDir(t)
	empty, err := loadState(dir)
	if err != nil || len(empty.Stagings) != 0 || len(empty.Subjects) != 0 {
		t.Fatalf("loadState of a fresh dir = %+v, %v", empty, err)
	}
	want := &nodeState{
		Version: stateVersion,
		Subjects: map[string]subject.SubjectState{
			"vol-1": {Active: 1, ActiveID: "att-1", Holders: map[string]subject.HolderState{"att-1": {Epoch: 1, Mode: subject.Active}}},
		},
		Stagings: map[string]stagingState{"att-1": {Request: []byte("request bytes"), KeySHA256: "00ff"}, "att-2": {Request: []byte("pending"), Pending: true}},
		Released: map[string]released{"att-0": {VolumeID: "vol-1", Epoch: 1}},
	}
	if err := saveState(dir, want); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(dir, stateFile))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("%s: %v, mode %v; want 0600", stateFile, err, fi.Mode().Perm())
	}
	got, err := loadState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("loadState = %+v, want %+v", got, want)
	}
	if err := os.WriteFile(filepath.Join(dir, stateFile), []byte(`{"version":9}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadState(dir); err == nil {
		t.Fatal("loadState accepted an unknown version")
	}
}

// TestWriteFileAtomicSyncsTheDirectory: the rename is made durable by
// syncing the directory after it.
func TestWriteFileAtomicSyncsTheDirectory(t *testing.T) {
	dir := shortDir(t)
	path := filepath.Join(dir, "f")
	var synced []string
	orig := syncDir
	syncDir = func(d string) error {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("the directory was synced before the rename: %v", err)
		}
		synced = append(synced, d)
		return orig(d)
	}
	t.Cleanup(func() { syncDir = orig })
	if err := writeFileAtomic(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(synced, []string{dir}) {
		t.Fatalf("synced %v, want [%s]", synced, dir)
	}
}
