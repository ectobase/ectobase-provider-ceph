// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/deploy/udev"
)

// TestInstallUdevRule: the rule is there when the plugin goes on, whatever was before,
// and one line says so.
func TestInstallUdevRule(t *testing.T) {
	for what, c := range map[string]struct {
		before func(t *testing.T, dir string)
		says   string
		waits  bool // for udev
		none   bool // no rule after it
	}{
		"a new boot":        {func(*testing.T, string) {}, "alone\" file=", true, false},
		"of another plugin": {func(t *testing.T, dir string) { put(t, rulePath(dir), "old") }, "alone\" file=", true, false},
		"a restart": {func(t *testing.T, dir string) {
			put(t, rulePath(dir), udev.Disks)
			age(t, rulePath(dir), time.Hour)
		}, "wrote=false", false, false},
		"a crash before udev read it": {func(t *testing.T, dir string) { put(t, rulePath(dir), udev.Disks) }, "wrote=false", true, false},
		"a crash while it was written": {func(t *testing.T, dir string) {
			put(t, rulePath(dir)+".new", "ha")
		}, "alone\" file=", true, false},
		"a clock that was set back": {func(t *testing.T, dir string) {
			put(t, rulePath(dir), udev.Disks)
			age(t, rulePath(dir), -time.Hour)
		}, "wrote=false", true, false},
		"udev does not run": {func(t *testing.T, dir string) { remove(t, filepath.Join(dir, "control")) }, "no udev runs", false, false},
		"systemd 262": {func(t *testing.T, dir string) {
			remove(t, filepath.Join(dir, "control"))
			if err := os.Symlink("/run/udev/io.systemd.Udev", filepath.Join(dir, "control")); err != nil {
				t.Fatal(err)
			}
		}, "alone\" file=", true, false},
		"no udev on the host": {func(t *testing.T, dir string) { remove(t, dir) }, "this host has no udev", false, true},
		"it cannot be written": {func(t *testing.T, dir string) {
			put(t, filepath.Join(dir, "rules.d"), "a file")
		}, "level=ERROR", false, true},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			dir := filepath.Join(t.TempDir(), "udev")
			put(t, filepath.Join(dir, "control"), "")
			c.before(t, dir)
			var log bytes.Buffer
			start := time.Now()
			InstallUdevRule(t.Context(), dir, slog.New(slog.NewTextHandler(&log, nil)))
			if took := time.Since(start); took > 3*time.Second != c.waits || took > 10*time.Second {
				t.Errorf("it took %v", took)
			}
			if said := log.String(); !strings.Contains(said, c.says) || strings.Count(said, "\n") != 1 {
				t.Errorf("it says %q, want one line with %q", said, c.says)
			}
			got, err := os.ReadFile(rulePath(dir))
			if c.none {
				if err == nil {
					t.Error("there is a rule")
				}
				return
			}
			if fi, serr := os.Stat(rulePath(dir)); err != nil || serr != nil || string(got) != udev.Disks || fi.Mode().Perm() != 0o644 {
				t.Errorf("the rule is %q (%v, %v)", got, err, serr)
			}
			if left, _ := filepath.Glob(filepath.Join(dir, "rules.d", "*.new")); len(left) != 0 {
				t.Errorf("%v is left", left)
			}
		})
	}
}

func rulePath(dir string) string { return filepath.Join(dir, "rules.d", udev.DisksFile) }

func put(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

func age(t *testing.T, path string, by time.Duration) {
	t.Helper()
	at := time.Now().Add(-by)
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

func remove(t *testing.T, path string) {
	t.Helper()
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
}
