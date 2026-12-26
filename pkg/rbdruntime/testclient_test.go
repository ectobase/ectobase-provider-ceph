// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

// TestClientsConnectBesideEachOther: a test's client reaches the OSDs from the host's
// address, also while ConnectWith states another client's. Else its caps do not hold,
// and it gets EPERM for no fault of the provider.
func TestClientsConnectBesideEachOther(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	_, key := publishKey(t, rt, id, 11)
	c := cephtest.Shared(t)
	conn, err := c.ConnectWith(key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)

	// The monitor of the other client takes its connection and says nothing.
	mon, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	other := *c
	other.MonHost, other.ConfPath = "[v2:"+mon.Addr().String()+"]", filepath.Join(t.TempDir(), "ceph.conf")
	conf, err := os.ReadFile(c.ConfPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other.ConfPath, []byte(strings.ReplaceAll(string(conf), c.MonHost, other.MonHost)+"\nclient_mount_timeout = 5\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		if conn, err := other.ConnectWith("nobody:" + secretOf(key) + ":127.99.1.2"); err == nil {
			conn.Shutdown()
		}
	}()
	silent, err := mon.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = silent.Close(); _ = mon.Close(); <-ended }()
	if from := silent.RemoteAddr().String(); !strings.HasPrefix(from, "127.99.1.2:") {
		t.Fatalf("the other client connects from %s: the test shows nothing", from)
	}

	img, err := openImage(t, conn, id)
	if err != nil {
		t.Fatalf("opening the image while another client connects: %v", err)
	}
	_ = img.Close()
}
