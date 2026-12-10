// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package pinned starts a child process whose parent-death signal
// (SysProcAttr.Pdeathsig) means what it says.
package pinned

import (
	"os/exec"
	"runtime"
)

// Start starts cmd from a goroutine locked to its OS thread, and keeps it
// locked until cmd exits; wait returns cmd.Wait's error. The parent-death
// signal fires when the thread that forked the child exits, not the
// process: Go ends a thread whenever a goroutine exits locked to it, so a
// child forked on a thread any goroutine may get would die at random. The
// pinned thread exits only with the process.
func Start(cmd *exec.Cmd) (wait func() error, err error) {
	started, done := make(chan error, 1), make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		started <- nil
		done <- cmd.Wait()
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return func() error { return <-done }, nil
}
