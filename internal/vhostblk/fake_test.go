// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package vhostblk_test

import (
	"encoding/binary"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/internal/vhostblk"
)

// stuckBackend serves the vhost-user handshake (it offers
// VIRTIO_F_VERSION_1) and then never completes a request, like a backend
// whose storage hangs.
func stuckBackend(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "vhostblk-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "vhost.sock")
	lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		for {
			conn, err := lis.AcceptUnix()
			if err != nil {
				return
			}
			go serveStuck(conn)
		}
	}()
	return sock
}

func serveStuck(conn *net.UnixConn) {
	defer func() { _ = conn.Close() }()
	var pending []byte
	buf, oob := make([]byte, 4096), make([]byte, 1024)
	le := binary.LittleEndian
	for {
		n, _, _, _, err := conn.ReadMsgUnix(buf, oob)
		if err != nil {
			return
		}
		pending = append(pending, buf[:n]...)
		for len(pending) >= 12 && len(pending) >= 12+int(le.Uint32(pending[8:])) {
			req, size := le.Uint32(pending[0:]), int(le.Uint32(pending[8:]))
			pending = pending[12+size:]
			if req == 1 { // GET_FEATURES
				reply := make([]byte, 20)
				le.PutUint32(reply[0:], 1)
				le.PutUint32(reply[4:], 0x1|0x4)
				le.PutUint32(reply[8:], 8)
				le.PutUint64(reply[12:], 1<<32)
				if _, err := conn.Write(reply); err != nil {
					return
				}
			}
		}
	}
}

// TestATimedOutReadBreaksTheClient: after a read times out the backend may
// still complete it into the shared memory, so the client refuses further
// reads at once instead of misreading the late completion.
func TestATimedOutReadBreaksTheClient(t *testing.T) {
	c, err := vhostblk.Dial(stuckBackend(t), 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.ReadAt(make([]byte, 512), 0); err == nil {
		t.Fatal("a read the backend never completed succeeded")
	}
	start := time.Now()
	_, err = c.ReadAt(make([]byte, 512), 0)
	if !errors.Is(err, vhostblk.ErrBroken) {
		t.Fatalf("a read after a timed-out one = %v, want ErrBroken", err)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("the read on a broken client took %v", took)
	}
}

// TestReadAfterClose: a closed client answers an error, not a panic.
func TestReadAfterClose(t *testing.T) {
	c, err := vhostblk.Dial(stuckBackend(t), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReadAt(make([]byte, 512), 0); !errors.Is(err, vhostblk.ErrClosed) {
		t.Fatalf("ReadAt after Close = %v, want ErrClosed", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("a second Close: %v", err)
	}
}

// TestDialTimesOut: Dial of a socket whose backend never answers gives up
// within its timeout.
func TestDialTimesOut(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "vhostblk-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	sock := filepath.Join(dir, "vhost.sock")
	lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lis.Close() }()
	start := time.Now()
	if _, err := vhostblk.Dial(sock, 300*time.Millisecond); err == nil {
		t.Fatal("Dial of a silent backend succeeded")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("Dial took %v", took)
	}
}
