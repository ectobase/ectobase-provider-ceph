// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/ectobase/ectobase/eri/subject"
)

const (
	// stateFile is the node's state, in the state directory.
	stateFile = "node.json"
	// stateVersion 3: krbd stagings (version 2 was qemu-storage-daemon's).
	stateVersion = 3
)

// nodeState is what the node persists.
type nodeState struct {
	Version int `json:"version"`
	// Subjects are the node-tier tracker's subjects.
	Subjects map[string]subject.SubjectState `json:"subjects,omitempty"`
	// Stagings are the live and the pending stagings, by attachment id.
	Stagings map[string]stagingState `json:"stagings,omitempty"`
	// Released are the unstaged attachments, for a repeated Promote and to
	// keep a released id off other volumes. Like the tracker's tombstones
	// they are never pruned; the state directory on /run starts empty at
	// each boot.
	Released map[string]released `json:"released,omitempty"`
}

// stagingState is one staging.
type stagingState struct {
	// Request is the StageRequest without its credential, as deterministic
	// protobuf bytes.
	Request []byte `json:"request"`
	// KeySHA256 is the hex SHA-256 of the credential, so a repeated Stage
	// with another key is told apart after a restart.
	KeySHA256 string `json:"keySHA256"`
	// Pending is set before the mapping is made and cleared once it
	// exists: a pending staging is one a crash may have interrupted. The
	// next Stage adopts or makes its mapping, an Unstage removes it.
	Pending bool `json:"pending,omitempty"`
	// Device is the mapping's device id: /dev/rbd<Device>. Valid unless
	// Pending.
	Device int `json:"device"`
	// Target is a read-write migration target's device-mapper staging
	// (target.go); nil for a plain mapping.
	Target *targetState `json:"target,omitempty"`
}

// released is an unstaged attachment, and the retirement evidence of its
// staging: the kernel clients its Unstage unmapped, and when.
type released struct {
	VolumeID string `json:"volumeID"`
	Epoch    int64  `json:"epoch"`
	// Unmapped are the client addresses (ip:port/nonce) of the mappings
	// the Unstage removed, the instances a fence of the attachment
	// blocklists: evidence that they write no more (design §4.24, source
	// retire). Empty when it found none.
	Unmapped []string   `json:"unmapped,omitempty"`
	At       *time.Time `json:"at,omitempty"`
}

// loadState reads the node's state; a missing file is an empty state.
func loadState(dir string) (*nodeState, error) {
	b, err := os.ReadFile(filepath.Join(dir, stateFile))
	if errors.Is(err, os.ErrNotExist) {
		return &nodeState{Version: stateVersion}, nil
	}
	if err != nil {
		return nil, err
	}
	var st nodeState
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, fmt.Errorf("decoding %s: %w", stateFile, err)
	}
	if st.Version != stateVersion {
		return nil, fmt.Errorf("%s version %d, want %d (version 2 is qemu-storage-daemon's: stop its daemons and remove the state directory)", stateFile, st.Version, stateVersion)
	}
	return &st, nil
}

// saveState writes the node's state atomically: a temporary file, a
// rename and a sync of the directory.
func saveState(dir string, st *nodeState) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, stateFile)
	tmp := path + ".tmp"
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
