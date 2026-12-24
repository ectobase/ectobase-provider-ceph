// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"slices"
	"time"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// Calls that wait in the kernel for Ceph. The kernel does not take them back, and
// one may outlive the call that made it, and the plugin: a process ends only when
// its last thread comes back from the kernel.

// callsFile has a lock for each attachment, held while the kernel maps or unmaps
// for it (inCall).
const callsFile = "calls"

// errNoAnswer: the kernel still waits for Ceph.
var errNoAnswer = errors.New("krbdplugin: Ceph does not answer")

// await runs call, which the kernel does not end while it waits for Ceph, and gives
// up on it after patience (errNoAnswer). It goes on then, and the next await of
// key, which names one attachment's, waits for it instead of making a second one.
func (n *Plugin) await(key string, patience time.Duration, call func() error) error {
	n.mu.Lock()
	answer := n.inKernel[key]
	if answer == nil {
		answer = make(chan error, 1)
		n.inKernel[key] = answer
		go func() { answer <- call() }()
	}
	n.mu.Unlock()
	select {
	case err := <-answer:
		n.mu.Lock()
		defer n.mu.Unlock()
		delete(n.inKernel, key)
		return err
	case <-time.After(patience):
		return fmt.Errorf("%w within %v", errNoAnswer, patience)
	}
}

// inCall runs call, which maps or unmaps for attachment att, with att's lock in
// callsFile, so that at most one is under way for it: errNoAnswer while an earlier
// one is, also one of a plugin that ended. sysfs does not tell: the kernel takes a
// mapping off its list first, and then waits for Ceph, its client alive.
//
// The lock is the open file's (F_OFD_SETLK), which the kernel closes with the
// process's last thread.
func (n *Plugin) inCall(att string, call func() error) error {
	f, err := os.OpenFile(filepath.Join(n.opts.StateDir, callsFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	h := fnv.New64a()
	_, _ = h.Write([]byte(att))
	// Two attachments with the same number only wait for each other.
	lock := unix.Flock_t{Type: unix.F_WRLCK, Start: int64(h.Sum64() >> 2), Len: 1}
	for deadline := time.Now().Add(n.opts.busyGrace); ; time.Sleep(5 * time.Millisecond) {
		err := unix.FcntlFlock(f.Fd(), unix.F_OFD_SETLK, &lock)
		switch {
		case err == nil:
			return call()
		case !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EACCES):
			return fmt.Errorf("locking %s: %w", f.Name(), err)
		case time.Now().After(deadline):
			return fmt.Errorf("%w: an earlier map or unmap of the attachment is not over", errNoAnswer)
		}
	}
}

// mapFor maps spec for attachment att.
func (n *Plugin) mapFor(ctx context.Context, att string, spec mapSpec) (id int, err error) {
	err = n.inCall(att, func() error {
		id, err = n.k.Map(ctx, spec)
		return err
	})
	return id, err
}

// errClientLeft: the kernel has a ceph client of the attachment that ended.
var errClientLeft = errors.New("krbdplugin: the kernel still has a client of the attachment")

// noClientLeft reads from the kernel whether it has a mapping or a ceph client of
// attachment att's users: errClientLeft if so. false: it cannot be told, as a list
// is not readable, or a client's user is not in it. The caller has the
// attachment's lock, and no call of the kernel for it is under way: a client is on
// no list before its session with the monitors.
func (n *Plugin) noClientLeft(att string) (bool, error) {
	ms, err := n.k.Mappings()
	if err != nil {
		return false, err
	}
	users, err := n.k.ClientUsers()
	for _, m := range ms {
		users = append(users, m.User)
	}
	for _, u := range users {
		if a, ok := rbdconn.AttachmentOfUser(u); ok && a == att {
			return false, fmt.Errorf("%w: %s", errClientLeft, u)
		}
	}
	if err == nil && slices.Contains(users, "") {
		err = errors.New("the kernel has a client without a name")
	}
	if err != nil {
		n.log.Warn("the plugin cannot tell whether a client of an ended attachment is left: its statement does not say so", "attachment", att, "error", err)
		return false, nil
	}
	return true, nil
}
