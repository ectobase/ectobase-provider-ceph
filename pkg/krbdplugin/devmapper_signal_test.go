// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// TestInterruptible: a system call that the kernel restarts after a signal, as it
// does device-mapper's suspend, ends all the same once its time is over. One that
// answers in time is left alone.
func TestInterruptible(t *testing.T) {
	fifo := filepath.Join(t.TempDir(), "fifo")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Open(fifo, unix.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(fd) }()
	read := func() error { _, err := unix.Read(fd, make([]byte, 1)); return err }
	for range 2 {
		done := make(chan error, 1)
		start := time.Now()
		go func() { done <- interruptible(100*time.Millisecond, read) }()
		select {
		case err := <-done:
			if !errors.Is(err, syscall.EINTR) || time.Since(start) < 100*time.Millisecond {
				t.Fatalf("a read without an answer: %v after %v, want EINTR", err, time.Since(start))
			}
		case <-time.After(10 * time.Second):
			_, _ = unix.Write(fd, []byte("x"))
			t.Fatal("the read goes on")
		}
	}
	if _, err := unix.Write(fd, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := interruptible(time.Hour, read); err != nil {
		t.Fatalf("a read with an answer: %v", err)
	}
}
