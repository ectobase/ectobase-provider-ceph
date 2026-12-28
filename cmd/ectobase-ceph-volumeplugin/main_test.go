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

	"github.com/ectobase/ectobase-provider-ceph/deploy/udev"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
)

// TestRun: the agent serves a VolumePlugin that passes the computelet's endpoint
// check, on a socket of mode 0600 whatever the umask, and stops when its
// context ends. The udev rule is on the host before it serves.
func TestRun(t *testing.T) {
	old := syscall.Umask(0)
	defer syscall.Umask(old)
	dir, err := os.MkdirTemp("/tmp", "vn-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	c, err := parseFlags([]string{"--endpoint=unix://" + filepath.Join(dir, "run", "vn.sock"), "--state-dir=" + filepath.Join(dir, "state"), "--cert-file=" + certFile, "--key-file=" + keyFile})
	if err != nil {
		t.Fatal(err)
	}
	c.node.RunDir = filepath.Join(dir, "boot")
	c.udevDir = filepath.Join(dir, "udev")
	if err := os.Mkdir(c.udevDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Without its certificate it does not serve, and says which file is missing.
	if err := run(t.Context(), c, slog.New(slog.DiscardHandler)); err == nil || !strings.Contains(err.Error(), "--cert-file") || !strings.Contains(err.Error(), certFile) {
		t.Fatalf("run without a certificate: %v", err)
	}
	eritest.NewCell(t).IssuePlugin(t, "host-a", dir)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, c, slog.New(slog.DiscardHandler)) }()

	conn, err := socket.Dial(c.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var caps map[string]string
	for deadline := time.Now().Add(10 * time.Second); ; {
		caps, err = computelet.CheckEndpoint(t.Context(), conn, volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("the computelet's endpoint check failed: %v", err)
	}
	if rule, err := os.ReadFile(filepath.Join(c.udevDir, "rules.d", udev.DisksFile)); err != nil || string(rule) != udev.Disks {
		t.Fatalf("the plugin serves, and the host's udev rule is %q: %v", rule, err)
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
