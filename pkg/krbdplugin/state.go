// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/ectobase/ectobase/eri/subject"
)

const (
	// stateFile is the node's state, in the state directory.
	stateFile = "node.json"
	// stateVersion 7: the fence watermark of a subject says up to which epoch the node
	// forgot attachments (dropOver), and one that was never staged has a record.
	stateVersion = 7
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
	// Records are the attachments of this boot, and like the tracker's tombstones
	// they go only for a later epoch of their volume (dropOver).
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
// the attachment was not staged in this boot, or it is forgotten (Plugin.forgot).
type record struct {
	VolumeID string `json:"volumeID"`
	Epoch    int64  `json:"epoch"`
	// Never: it was unstaged without a Stage before. The record is there for its epoch
	// (dropOver), and Ended and Drained are set.
	Never bool `json:"never,omitempty"`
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

// dropOver forgets what ended here of volume vol below epoch, which a new attachment of
// it is staged at. Else the state would grow with every disk that comes back.
//
// Nobody asks for it any more: a backend publishes an epoch only once every holder below
// it is released, which took what the plugin said of it, or fenced. Only a migration's
// source is left beside its target, and that is on another host.
//
// What stays is one number, the highest epoch forgotten: the tracker's fence watermark,
// which nothing else raises on a node. It refuses each Stage up to it, as the
// tombstones did, and tells what is forgotten from what never was here (forgot). So
// it stays below every live holder. The caller holds the volume's lock, and saves the
// state.
func (n *Plugin) dropOver(vol string, epoch int64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	st, ok := n.tracker.Snapshot(vol)
	if !ok {
		return nil
	}
	for _, h := range st.Holders {
		epoch = min(epoch, h.Epoch)
	}
	over := map[string]bool{}
	for att, r := range n.records {
		// With a staging its device may still be here.
		if r.VolumeID == vol && r.Ended && r.Drained && r.Epoch > 0 && r.Epoch < epoch && n.stagings[att] == nil {
			over[att] = true
			st.FencedUpTo = max(st.FencedUpTo, r.Epoch)
		}
	}
	if len(over) == 0 {
		return nil
	}
	st.ReleasedIDs = slices.DeleteFunc(st.ReleasedIDs, func(att string) bool { return over[att] })
	st.ReleasedTargets = slices.DeleteFunc(st.ReleasedTargets, func(e int64) bool { return e <= st.FencedUpTo })
	if err := n.tracker.Restore(vol, st); err != nil {
		return err
	}
	maps.DeleteFunc(n.records, func(att string, _ *record) bool { return over[att] })
	return nil
}

// forgot reports whether an attachment of volume vol at epoch that has no record may
// have been here in this boot (dropOver). The caller holds n.mu.
func (n *Plugin) forgot(vol string, epoch int64) bool {
	st, ok := n.tracker.Snapshot(vol)
	return ok && epoch <= st.FencedUpTo
}
