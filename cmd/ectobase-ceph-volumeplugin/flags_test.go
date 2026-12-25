// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

var certificate = []string{"--cert-file=/tls.crt", "--key-file=/tls.key"}

func TestParseFlags(t *testing.T) {
	c, err := parseFlags(certificate)
	if err != nil {
		t.Fatal(err)
	}
	if c.endpoint != "unix:///run/ectobase/plugins/ceph-volume-plugin.sock" || c.node.StateDir != "/var/lib/ectobase/ceph-volumeplugin" ||
		c.node.DeviceGroup != "" || c.node.MapTimeout != 30*time.Second || c.level != slog.LevelInfo ||
		c.node.CertFile != "/tls.crt" || c.node.KeyFile != "/tls.key" {
		t.Fatalf("defaults %+v", c)
	}
	c, err = parseFlags(append([]string{"--endpoint=unix:///tmp/vn.sock", "--state-dir=/tmp/vn", "--map-timeout=3s", "--device-group=kvm", "--log-level=debug"}, certificate...))
	if err != nil {
		t.Fatal(err)
	}
	if c.endpoint != "unix:///tmp/vn.sock" || c.node.StateDir != "/tmp/vn" || c.node.MapTimeout != 3*time.Second || c.node.DeviceGroup != "kvm" || c.level != slog.LevelDebug {
		t.Fatalf("parsed %+v", c)
	}
	if _, err := parseFlags(append([]string{"--endpoint=tcp://127.0.0.1:1"}, certificate...)); err == nil {
		t.Fatal("a TCP endpoint was accepted")
	}
}

func TestParseFlagsRejects(t *testing.T) {
	for _, args := range [][]string{nil, certificate[:1], certificate[1:]} {
		if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "--cert-file and --key-file are required") {
			t.Errorf("parseFlags(%q): %v", args, err)
		}
	}
	for _, args := range [][]string{{"--log-level=loud"}, {"--bogus"}, {"--map-timeout=soon"}, {"--endpoint=unix://relative.sock"}} {
		args = append(args, certificate...)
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
