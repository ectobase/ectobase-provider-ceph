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

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

const (
	// stateFile is the node's state, in the state directory.
	stateFile = "node.json"
	// initFile is InitState's word, until the plugin takes it.
	initFile = "initialized"
	// stateVersion 5: the host's generations, and why an attachment's end is unsure.
	stateVersion = 5
)

// nodeState is what the node persists.
type nodeState struct {
	Version int `json:"version"`
	// BootID is the host's boot the state was written in: with another one,
	// every staging in it is gone.
	BootID string `json:"bootID"`
	// Incomplete: the state began without InitState's word, so the host may have
	// had attachments that are not in it. Nothing is staged until the word comes.
	Incomplete bool `json:"incomplete,omitempty"`
	// Generations are the host generations that something was staged under here
	// (HostIncarnation.generation), each with the boot of the first Stage. Never
	// pruned: there is one for each start of the host.
	Generations map[string]string `json:"generations,omitempty"`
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
// outlives the staging, a restart and a reboot. No record in a complete state:
// this host never staged the attachment.
type record struct {
	VolumeID string `json:"volumeID"`
	Epoch    int64  `json:"epoch"`
	// Generation is the host generation that it was last staged under.
	Generation string `json:"generation,omitempty"`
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
	// Failed: it is unsure for more than a cut or a restart. A flush failed or has no
	// known end, somebody took the mapping, or the state was lost. It stays, and the
	// statement gives no reason (Plugin.reason).
	Failed bool `json:"failed,omitempty"`
	// CutOff: it is unsure because the backend had cut its client off.
	CutOff bool `json:"cutOff,omitempty"`
}

// doubt puts on record that writes may be missing for more than a cut or a restart.
func (r *record) doubt() { r.Unsure, r.Failed = true, true }

// flushState is how far a flush is.
type flushState string

const (
	// flushStarted: its outcome is not known. A plugin that starts with it
	// never learns: the kernel reports a failed write of the page cache once.
	flushStarted flushState = "started"
	flushDone    flushState = "done"
)

// InitState says that this host is new to its volume plugin: whatever the state
// in dir does not know, was never here. Only who set the host up knows that, or
// who saw to it, after the state was lost, that every attachment of the host
// ended. It refuses while an attachment is mapped, and does nothing for a state
// that is complete. A running plugin takes the word at its next call.
func InitState(dir string) error {
	ms, err := (&sysfsKernel{bus: "/sys/bus/rbd"}).Mappings()
	if err != nil {
		return err
	}
	for _, m := range ms {
		if att, ok := rbdconn.AttachmentOfUser(m.User); ok {
			return fmt.Errorf("the host is not new: attachment %s is mapped as rbd device %d", att, m.ID)
		}
	}
	return writeInit(dir)
}

func writeInit(dir string) error {
	if st, err := loadState(dir); err != nil || !st.Incomplete {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, initFile), os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	return syncDir(dir)
}

// takeInit removes InitState's word for good, and reports whether there was one.
func takeInit(dir string) (bool, error) {
	err := os.Remove(filepath.Join(dir, initFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// loadState reads the node's state. Without a file it is empty, and incomplete:
// a lost state looks like a new host's.
func loadState(dir string) (*nodeState, error) {
	b, err := os.ReadFile(filepath.Join(dir, stateFile))
	if errors.Is(err, os.ErrNotExist) {
		return &nodeState{Version: stateVersion, Incomplete: true}, nil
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
	return syncDir(dir)
}
