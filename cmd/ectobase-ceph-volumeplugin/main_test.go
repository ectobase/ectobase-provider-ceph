// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/pkg/computelet"

	"github.com/ectobase/ectobase-provider-ceph/pkg/krbdplugin"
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
	// Up, and not ready: nobody said yet that the host is new.
	deadline := time.Now().Add(10 * time.Second)
	for runMain([]string{"probe", "--live", "--endpoint=" + c.endpoint}) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the plugin does not come up")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if code := runMain([]string{"probe", "--endpoint=" + c.endpoint}); code == 0 {
		t.Fatal("the plugin is ready without a state")
	}
	if code := runMain([]string{"state", "init", "--state-dir=" + c.node.StateDir}); code != 0 {
		t.Fatalf("state init: exit %d", code)
	}
	var caps map[string]string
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

	// A state that cannot be read: it does not serve at all.
	if err := os.WriteFile(filepath.Join(c.node.StateDir, "node.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), c, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("the plugin served without reading its state")
	}
	if _, err := computelet.CheckEndpoint(t.Context(), conn, volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName); status.Code(errors.Unwrap(err)) != codes.Unavailable {
		t.Fatalf("its socket answers %v, want Unavailable", err)
	}
}

// TestOnePluginPerState: a second plugin does nothing before the first ended.
func TestOnePluginPerState(t *testing.T) {
	dir, log := t.TempDir(), slog.New(slog.DiscardHandler)
	unlock, err := lockState(t.Context(), dir, log)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if _, err := lockState(ctx, dir, log); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a second plugin: %v, want it to wait", err)
	}
	unlock()
	again, err := lockState(t.Context(), dir, log)
	if err != nil {
		t.Fatal(err)
	}
	again()
}

// TestStateMustSurviveAReboot: a state directory in memory is refused.
func TestStateMustSurviveAReboot(t *testing.T) {
	dir, err := os.MkdirTemp("/dev/shm", "vn-")
	if err != nil {
		t.Skipf("no memory file system: %v", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if err := krbdplugin.CheckStateDir(dir); err == nil {
		t.Fatal("a state directory in memory was accepted")
	}
	if got := runMain([]string{"--endpoint=unix://" + filepath.Join(dir, "s.sock"), "--state-dir=" + filepath.Join(dir, "state")}); got != 1 {
		t.Fatalf("the plugin with its state in memory exited %d, want 1", got)
	}
}

// TestStateInit: the word that a host is new is given by hand, for a state
// directory that lasts.
func TestStateInit(t *testing.T) {
	// The package's directory is on a disk, a temporary one maybe not.
	dir, err := os.MkdirTemp(".", "state-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	for _, tc := range []struct {
		args []string
		want int
	}{
		{[]string{"state"}, 2},
		{[]string{"state", "reset"}, 2},
		{[]string{"state", "init", "--state-dir=" + dir, "x"}, 2},
		{[]string{"state", "init", "--state-dir=" + dir}, 0},
	} {
		if got := runMain(tc.args); got != tc.want {
			t.Errorf("%v: exit %d, want %d", tc.args, got, tc.want)
		}
	}
}
