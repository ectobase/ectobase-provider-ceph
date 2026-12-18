// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// TestRun: the agent serves a VolumePlugin that passes the computelet's endpoint
// check, on a socket of mode 0600 whatever the umask, and stops when its
// context ends.
func TestRun(t *testing.T) {
	old := syscall.Umask(0)
	defer syscall.Umask(old)
	dir, err := os.MkdirTemp("/tmp", "vn-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	c, err := parseFlags([]string{"--endpoint=unix://" + filepath.Join(dir, "run", "vn.sock"), "--state-dir=" + filepath.Join(dir, "state")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, c, slog.New(slog.DiscardHandler)) }()

	conn, err := socket.Dial(c.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var caps map[string]string
	deadline := time.Now().Add(10 * time.Second)
	for {
		caps, err = computelet.CheckEndpoint(t.Context(), conn, volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("the computelet's endpoint check failed: %v", err)
	}
	if caps["eri.ectobase.dev/volume-drivers"] != "ceph-rbd" {
		t.Fatalf("capabilities %v", caps)
	}
	if fi, err := os.Stat(strings.TrimPrefix(c.endpoint, "unix://")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the VolumePlugin socket: %v, %v; want mode 0600", fi.Mode(), err)
	}
	// The chart's exec probes: probe, the command.
	if code := runMain([]string{"probe", "--endpoint=" + c.endpoint}); code != 0 {
		t.Fatalf("probe: exit %d, want 0", code)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not stop")
	}
}
