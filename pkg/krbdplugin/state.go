// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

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
	stateFile = "node.json"
	// stateVersion 4: records of what each attachment's end is worth.
	stateVersion = 4
)

// nodeState is what the node persists.
type nodeState struct {
	Version int `json:"version"`
	// BootID is the host's boot the state was written in: with another one,
	// every staging in it is gone.
	BootID string `json:"bootID"`
	// Subjects are the node-tier tracker's subjects.
	Subjects map[string]subject.SubjectState `json:"subjects,omitempty"`
	// Stagings are the live and the pending stagings, by attachment id.
	Stagings map[string]stagingState `json:"stagings,omitempty"`
	// Records are the attachments this host ever staged. Like the tracker's
	// tombstones they are never pruned.
	Records map[string]*record `json:"records,omitempty"`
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
	// DM is the staging's device-mapper device (dm.go); nil for a read-only
	// staging, whose device is the mapping itself.
	DM *dmState `json:"dm,omitempty"`
}

// record is what an attachment's end on this host is worth (unstage.go). It
// outlives the staging, a restart and a reboot. No record: this host never
// staged the attachment.
type record struct {
	VolumeID string `json:"volumeID"`
	Epoch    int64  `json:"epoch"`
	// Clients are the kernel clients of every mapping the attachment had
	// here, as Ceph names them (rbdconn.ClientName). A client is on record
	// before its device may be written.
	Clients []string `json:"clients,omitempty"`
	// Writable: a guest may have written. Saved before the device can take a
	// write.
	Writable bool `json:"writable,omitempty"`
	// Ended: an Unstage came. The host never stages the attachment again.
	Ended bool `json:"ended,omitempty"`
	// Flush is how far the flush of the ending device is.
	Flush flushState `json:"flush,omitempty"`
	// Drained: the flush is over, and every request of the device was
	// answered. Nothing is written after it: what the record says is final.
	Drained bool `json:"drained,omitempty"`
	// Unsure: writes the guest was told are done may be missing. Unsettled:
	// nobody saw every request of a client answered. Both stay.
	Unsure    bool `json:"unsure,omitempty"`
	Unsettled bool `json:"unsettled,omitempty"`
}

// flushState is how far a flush is.
type flushState string

const (
	// flushStarted: its outcome is not known. A plugin that starts with it
	// never learns: the kernel reports a failed write of the page cache once.
	flushStarted flushState = "started"
	flushDone    flushState = "done"
)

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
		return nil, fmt.Errorf("%s has version %d, want %d: it is of another release of the plugin (docs/operations.md)", stateFile, st.Version, stateVersion)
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
