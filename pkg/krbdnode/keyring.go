// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdnode

import (
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"time"

	"golang.org/x/sys/unix"
)

// keyTTL is the backstop of a mapping's key: the keyring drops it after
// this, should its invalidation fail. The kernel reads the key when it
// parses the add's options, at once.
const keyTTL = 5 * time.Second

// withKey runs fn with a key of keyType named desc, holding secret, in the
// calling thread's keyring, and invalidates the key when fn returns.
// secret is cleared once the keyring has it.
//
// The goroutine is locked to its OS thread throughout: a thread keyring is
// that thread's alone (so is a process keyring, among the Go runtime's
// threads that existed before it was made), and the kernel looks the key
// up in the keyrings of the thread that writes add_single_major. The
// invalidation, too, needs the key's possessor.
func withKey(log *slog.Logger, keyType, desc string, secret []byte, ttl time.Duration, fn func() error) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	id, err := unix.AddKey(keyType, desc, secret, unix.KEY_SPEC_THREAD_KEYRING)
	clear(secret)
	if err != nil {
		return fmt.Errorf("adding the key to the keyring: %w", err)
	}
	invalidate := func() {
		if _, err := unix.KeyctlInt(unix.KEYCTL_INVALIDATE, id, 0, 0, 0); err != nil {
			log.Warn("invalidating a mapping's key; its timeout drops it", "key", desc, "timeout", ttl, "error", err)
		}
	}
	secs := int(math.Ceil(ttl.Seconds()))
	if _, err := unix.KeyctlInt(unix.KEYCTL_SET_TIMEOUT, id, max(secs, 1), 0, 0); err != nil {
		invalidate()
		return fmt.Errorf("setting the key's timeout: %w", err)
	}
	err = fn()
	invalidate()
	return err
}
