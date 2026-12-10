// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ectobase/ectobase/eri/subject"
)

const (
	// stateFile is the node's state, in the state directory.
	stateFile    = "node.json"
	stateVersion = 2
)

// nodeState is what the node persists (Decision 20).
type nodeState struct {
	Version int `json:"version"`
	// Subjects are the node-tier tracker's subjects.
	Subjects map[string]subject.SubjectState `json:"subjects,omitempty"`
	// Stagings are the live and the pending stagings, by attachment id.
	Stagings map[string]stagingState `json:"stagings,omitempty"`
	// Released are the unstaged attachments, for a repeated Promote and to
	// keep a released id off other volumes. Like the tracker's tombstones
	// they are never pruned: they grow by one small entry per attachment
	// staged since boot, and the state directory on /run (tmpfs) starts
	// empty at each boot.
	Released map[string]released `json:"released,omitempty"`
}

// stagingState is one staging.
type stagingState struct {
	// Request is the StageRequest without its credential, as deterministic
	// protobuf bytes. The credential is kept only where the staging needs
	// it, in its keyring (ERI spec §7).
	Request []byte `json:"request"`
	// KeySHA256 is the hex SHA-256 of the credential, so a repeated Stage
	// with another key is still told apart after a restart.
	KeySHA256 string `json:"keySHA256"`
	// Pending is set before the staging's daemon starts and cleared once
	// it serves: a pending staging is one a crash may have interrupted. Its
	// daemon, if any, is not adopted: the next Stage restarts it, an
	// Unstage removes it.
	Pending bool `json:"pending,omitempty"`
}

type released struct {
	VolumeID string `json:"volumeID"`
	Epoch    int64  `json:"epoch"`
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
		return nil, fmt.Errorf("%s version %d, want %d", stateFile, st.Version, stateVersion)
	}
	return &st, nil
}

// saveState writes the node's state atomically.
func saveState(dir string, st *nodeState) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, stateFile), b, 0o600)
}

// writeFileAtomic writes path through a temporary file, a rename and a sync
// of the directory, so the new file survives a crash. The
// file has mode perm exactly: a leftover temporary file of another mode is
// replaced, not reused.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	tmp := path + ".tmp"
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Chmod(perm)
	}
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
	return syncDir(filepath.Dir(path))
}

// syncDir fsyncs directory dir, making a rename in it durable. A variable
// for tests.
var syncDir = func(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
