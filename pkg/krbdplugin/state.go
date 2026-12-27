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
	// stateVersion 6: of one boot of the host.
	stateVersion = 6
)

// nodeState is what the node persists. It is of one boot of the host: with the boot
// go the devices, and a disk of an earlier one is told by the name of the generation
// it was staged under (subject.OfBoot).
type nodeState struct {
	Version int `json:"version"`
	// BootID is the host's boot the state was written in.
	BootID string `json:"bootID"`
	// Incomplete: the state of this boot was lost, so the host may have had
	// attachments that are not in it. Nothing is staged until the host restarts.
	Incomplete bool `json:"incomplete,omitempty"`
	// Subjects are the node-tier tracker's subjects.
	Subjects map[string]subject.SubjectState `json:"subjects,omitempty"`
	// Stagings are the live and the pending stagings, by attachment id.
	Stagings map[string]stagingState `json:"stagings,omitempty"`
	// Records are the attachments staged in this boot. Like the tracker's
	// tombstones they are not pruned before it ends.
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
// outlives the staging and a restart of the plugin. No record in a complete state:
// the attachment was not staged in this boot.
type record struct {
	VolumeID string `json:"volumeID"`
	Epoch    int64  `json:"epoch"`
	// Generation is the host generation, of this boot, that it was last staged under.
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
	// statement gives no reason (record.reason).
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

// bootFile is the mark that the plugin has begun in the present boot of the host: the
// boot's id, in RunDir. A new boot's state and one that somebody deleted look alike;
// only the first begins empty. It is written after the state: a plugin killed in
// between finds the state. It does not name the state directory: another one is not
// the state of this boot either.
func (o *Options) bootFile() string {
	return filepath.Join(o.RunDir, "ceph-volumeplugin.boot")
}

// begun reports whether the plugin began before in boot bootID.
func (o *Options) begun(bootID string) (bool, error) {
	b, err := os.ReadFile(o.bootFile())
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return string(b) == bootID, err
}

// begin notes that the plugin began in boot bootID.
func (o *Options) begin(bootID string) error {
	if err := os.MkdirAll(o.RunDir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(o.bootFile(), []byte(bootID), 0o600)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// loadState reads the node's state of boot bootID. If there is none, it is empty, and
// incomplete if the plugin had begun in that boot.
func loadState(dir, bootID string, begun bool) (*nodeState, error) {
	empty := &nodeState{Version: stateVersion, BootID: bootID, Incomplete: begun}
	b, err := os.ReadFile(filepath.Join(dir, stateFile))
	if errors.Is(err, os.ErrNotExist) {
		return empty, nil
	}
	if err != nil {
		return nil, err
	}
	var st nodeState
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, fmt.Errorf("decoding %s: %w", stateFile, err)
	}
	if st.BootID != bootID {
		return empty, nil
	}
	if st.Version != stateVersion {
		return nil, fmt.Errorf("%s has version %d, want %d: it is of another release of the plugin (https://ceph.ectobase.dev/operate/#update)", stateFile, st.Version, stateVersion)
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
