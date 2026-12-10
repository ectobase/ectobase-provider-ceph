// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"log/slog"
	"testing"
	"time"
)

func TestParseFlags(t *testing.T) {
	c, err := parseFlags(nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.endpoint != "unix:///run/ectobase/ceph-volume-node.sock" || c.node.StateDir != "/run/ectobase/ceph-volumenode" ||
		c.node.QemuStorageDaemon != "qemu-storage-daemon" || c.node.SocketGroup != "" || c.level != slog.LevelInfo {
		t.Fatalf("defaults %+v", c)
	}
	c, err = parseFlags([]string{"--endpoint=unix:///tmp/vn.sock", "--state-dir=/tmp/vn", "--stop-timeout=3s", "--socket-group=kvm", "--log-level=debug"})
	if err != nil {
		t.Fatal(err)
	}
	if c.endpoint != "unix:///tmp/vn.sock" || c.node.StateDir != "/tmp/vn" || c.node.StopTimeout != 3*time.Second || c.node.SocketGroup != "kvm" || c.level != slog.LevelDebug {
		t.Fatalf("parsed %+v", c)
	}
	if _, err := parseFlags([]string{"--endpoint=tcp://127.0.0.1:1"}); err == nil {
		t.Fatal("a TCP endpoint was accepted")
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for _, args := range [][]string{{"--log-level=loud"}, {"--bogus"}, {"--stop-timeout=soon"}, {"--endpoint=unix://relative.sock"}} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) succeeded", args)
		}
	}
}

func TestRunMainUsageAndErrors(t *testing.T) {
	if got := runMain([]string{"--help"}); got != 0 {
		t.Errorf("--help exited %d, want 0", got)
	}
	if got := runMain([]string{"--bogus"}); got != 2 {
		t.Errorf("a bad flag exited %d, want 2", got)
	}
}
