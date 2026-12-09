// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ceph/go-ceph/rados"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/subject"
)

const (
	// stateObject is the RADOS object, in each volume's namespace, holding
	// the volume's record.
	stateObject = "ectobase.state"
	// lockName is the cls_lock on stateObject.
	lockName = "ectobase.state"
	// lockDuration bounds how long a crashed holder blocks the record.
	lockDuration = 30 * time.Second
	// lockRetry is how often a busy lock is tried again.
	lockRetry = 50 * time.Millisecond
	// recordVersion is the record format.
	recordVersion = 1
)

// phase is a volume's import state.
type phase string

const (
	phaseProvisioning phase = "PROVISIONING"
	phaseReady        phase = "READY"
	phaseFailed       phase = "FAILED"
)

// record is a volume's persistent state.
type record struct {
	Version int `json:"version"`
	// Requested is the size of the first CreateVolume: the volume's size
	// identity. Size is the current size.
	Requested int64 `json:"requested"`
	Size      int64 `json:"size"`
	// Source is the source's identity; nil for a volume without one.
	Source *sourceID `json:"source,omitempty"`
	Phase  phase     `json:"phase"`
	// Message explains Phase; Reason is the ERI reason of a FAILED volume.
	// Neither ever contains a credential.
	Message string `json:"message,omitempty"`
	Reason  string `json:"reason,omitempty"`
	// ImportAttempts counts the imports started; an import writes its
	// outcome only while it is the latest attempt.
	ImportAttempts int `json:"importAttempts,omitempty"`
	// Tracker is the ERI subject state of the volume (backend tier).
	Tracker *subject.SubjectState `json:"tracker,omitempty"`
	// Attachments are the attachments ever published, by id.
	Attachments map[string]*attachment `json:"attachments,omitempty"`
}

// sourceID is a source's identity: its reference and digest, never its
// credentials.
type sourceID struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest,omitempty"`
}

func (a *sourceID) equal(b *sourceID) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// attachment is one Publish: what a repeat must match, and whether it was
// released.
type attachment struct {
	Epoch    int64        `json:"epoch"`
	Mode     subject.Mode `json:"mode"`
	ReadOnly bool         `json:"readOnly,omitempty"`
	Released bool         `json:"released,omitempty"`
}

// tracker returns a backend-tier tracker holding the record's subject state
// for volume id.
func (r *record) tracker(id string) (*subject.Tracker, error) {
	t := subject.NewTracker(subject.BackendTier)
	if r.Tracker != nil {
		if err := t.Restore(id, *r.Tracker); err != nil {
			return nil, fmt.Errorf("volume %s's tracker state: %w", id, err)
		}
	}
	return t, nil
}

// setTracker stores t's state for volume id in the record.
func (r *record) setTracker(t *subject.Tracker, id string) {
	if s, ok := t.Snapshot(id); ok {
		r.Tracker = &s
	} else {
		r.Tracker = nil
	}
}

// errNoVolume: the volume's namespace does not exist.
var errNoVolume = errors.New("no such volume")

// store reads and writes volume records under their locks.
type store struct {
	c       *cluster
	timeout time.Duration
}

// locked is a volume's record, read under the lock.
type locked struct {
	ioctx *rados.IOContext
	// rec is nil when the volume has no record.
	rec     *record
	dropped bool
}

// save writes rec as the volume's record.
func (l *locked) save(rec *record) error {
	rec.Version = recordVersion
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := l.ioctx.WriteFull(stateObject, b); err != nil {
		return fmt.Errorf("writing the volume record: %w", err)
	}
	l.rec = rec
	return nil
}

// drop deletes the record; the lock goes with it.
func (l *locked) drop() error {
	if err := l.ioctx.Delete(stateObject); err != nil && !errors.Is(err, rados.ErrNotFound) {
		return fmt.Errorf("deleting the volume record: %w", err)
	}
	l.dropped, l.rec = true, nil
	return nil
}

// withLock runs fn with volume id's record under the record's lock. Without
// the volume's namespace it returns errNoVolume and does not call fn. A lock
// that stays busy past the store's timeout is Unavailable.
func (s *store) withLock(ctx context.Context, id string, fn func(*locked) error) error {
	ok, err := s.c.namespaceExists(id)
	if err != nil {
		return err
	}
	if !ok {
		return errNoVolume
	}
	ioctx, err := s.c.ioctx(id)
	if err != nil {
		return err
	}
	defer ioctx.Destroy()
	cookie := newCookie()
	if err := s.lock(ctx, ioctx, cookie); err != nil {
		return err
	}
	l := &locked{ioctx: ioctx}
	defer func() {
		if !l.dropped {
			_, _ = ioctx.Unlock(stateObject, lockName, cookie)
		}
	}()
	if l.rec, err = readRecord(ioctx); err != nil {
		return err
	}
	return fn(l)
}

func (s *store) lock(ctx context.Context, ioctx *rados.IOContext, cookie string) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for {
		// 0: taken. -EBUSY: another cookie holds it (go-ceph returns it with
		// a nil error). Taking it creates stateObject if needed.
		ret, err := ioctx.LockExclusive(stateObject, lockName, cookie, "ectobase volume record", lockDuration, nil)
		if err != nil {
			return fmt.Errorf("locking the volume record: %w", err)
		}
		if ret == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return status.Errorf(codes.Unavailable, "the volume record is locked by another call: %v", ctx.Err())
		case <-time.After(lockRetry):
		}
	}
}

// readRecord reads the record; an empty or missing object is no record.
func readRecord(ioctx *rados.IOContext) (*record, error) {
	st, err := ioctx.Stat(stateObject)
	if errors.Is(err, rados.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading the volume record: %w", err)
	}
	if st.Size == 0 {
		return nil, nil
	}
	buf := make([]byte, st.Size)
	n, err := ioctx.Read(stateObject, buf, 0)
	if err != nil {
		return nil, fmt.Errorf("reading the volume record: %w", err)
	}
	var rec record
	if err := json.Unmarshal(buf[:n], &rec); err != nil {
		return nil, fmt.Errorf("decoding the volume record: %w", err)
	}
	if rec.Version != recordVersion {
		return nil, fmt.Errorf("volume record version %d, want %d", rec.Version, recordVersion)
	}
	return &rec, nil
}

func newCookie() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
