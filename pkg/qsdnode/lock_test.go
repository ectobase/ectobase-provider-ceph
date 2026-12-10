// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"bytes"
	"syscall"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
	"github.com/ectobase/ectobase-provider-ceph/internal/vhostblk"
)

// dialStaged connects to a staging's socket, with timeout per request.
func dialStaged(t testing.TB, n *Node, att string, timeout time.Duration) *vhostblk.Client {
	t.Helper()
	c, err := vhostblk.Dial(n.socket(att), timeout)
	if err != nil {
		t.Fatalf("connecting to %s's socket: %v", att, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func writeBlock(t testing.TB, c *vhostblk.Client, who string, b []byte, off int64) {
	t.Helper()
	if _, err := c.WriteAt(b, off); err != nil {
		t.Fatalf("%s's write: %v", who, err)
	}
	if err := c.Flush(); err != nil {
		t.Fatalf("%s's flush: %v", who, err)
	}
}

// TestTwoDaemonsShareTheExclusiveLock: a migration stages one volume
// twice, source and target, each daemon writing as its attachment's user,
// whose mon caps are 'allow r' (rbdconn.Caps). The image's exclusive lock
// passes between them on request. When its owner dies without being
// fenced, the next writer breaks the lock once the dead owner's watch has
// timed out: without blocklisting it, which its key may not do
// (rbd_blocklist_on_break_lock = false in the staging's conf).
func TestTwoDaemonsShareTheExclusiveLock(t *testing.T) {
	vol := newVolume(t, nil)
	src, dst := newID("att"), newID("att")
	n := newNodeIn(t, shortDir(t))
	srcReq, dstReq := stageReq(t, vol, src, 1, active), stageReq(t, vol, dst, 2, target)
	unstageLater(t, n, srcReq)
	unstageLater(t, n, dstReq)
	if _, err := n.Stage(t.Context(), srcReq); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Stage(t.Context(), dstReq); err != nil {
		t.Fatal(err)
	}
	a, b := dialStaged(t, n, src, 30*time.Second), dialStaged(t, n, dst, 90*time.Second)
	one, two, three := ocitest.Pattern(4096, 81), ocitest.Pattern(4096, 82), ocitest.Pattern(4096, 83)
	writeBlock(t, a, "the source", one, 0)
	writeBlock(t, b, "the target", two, 4096)
	writeBlock(t, a, "the source again", one, 8192)
	got := make([]byte, 3*4096)
	if _, err := b.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, bytes.Join([][]byte{one, two, one}, nil)) {
		t.Fatal("the target does not read what both daemons wrote")
	}

	// The source owns the lock; it dies without a fence.
	if err := syscall.Kill(n.daemonPID(src), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	writeBlock(t, b, "the target (its source dead)", three, 0)
	t.Logf("the target took the dead source's lock in %v", time.Since(start).Round(time.Second))
	if _, err := b.ReadAt(got[:4096], 0); err != nil || !bytes.Equal(got[:4096], three) {
		t.Fatalf("the target's write after the source died does not read back (%v)", err)
	}
}
