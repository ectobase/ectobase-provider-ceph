// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package testreap cleans up what a test process started, even when the
// process dies without its deferred cleanups: a test timeout panics, a
// SIGKILL ends it. Each resource is named after its owner's pid
// (prefix-<pid>-...): a watcher in a session of its own cleans up once the
// owner is gone (OnExit), and the next owner of the prefix removes what a
// dead owner left (Orphaned), should the watcher have died too.
package testreap

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// Prefix is the start of a name of this process's resources of kind:
// kind-<pid>-.
func Prefix(kind string) string { return fmt.Sprintf("%s-%d-", kind, os.Getpid()) }

// Orphaned reports whether name, of kind, belongs to a process that is
// gone (kind-<pid>-...).
func Orphaned(kind, name string) bool {
	rest, ok := strings.CutPrefix(name, kind+"-")
	if !ok {
		return false
	}
	pidStr, _, ok := strings.Cut(rest, "-")
	if !ok {
		return false
	}
	pid, err := strconv.Atoi(pidStr)
	if err != nil || pid <= 0 {
		return false
	}
	return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
}

// OrphanedDirs returns the directories in os.TempDir() of kind whose owner
// is gone.
func OrphanedDirs(kind string) []string {
	matches, _ := filepath.Glob(filepath.Join(os.TempDir(), kind+"-*"))
	var out []string
	for _, m := range matches {
		if Orphaned(kind, filepath.Base(m)) {
			out = append(out, m)
		}
	}
	return out
}

// OnExit starts a watcher that runs the shell script once this process
// is gone, in a session of its own, so that it outlives the process; stop
// ends the watcher without running the script.
func OnExit(script string) (stop func(), err error) {
	cmd := exec.Command("sh", "-c", fmt.Sprintf("while kill -0 %d 2>/dev/null; do sleep 1; done; %s", os.Getpid(), script))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("testreap: starting the watcher: %w", err)
	}
	return func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}, nil
}

// Quote quotes s for a shell script.
func Quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }
