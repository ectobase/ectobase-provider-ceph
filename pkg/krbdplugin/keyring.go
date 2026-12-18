// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// errAddKey: the keyring refused the key (add_key).
var errAddKey = errors.New("adding the key to the keyring")

// errKeyUnsupported: the kernel's libceph cannot use the key's type.
var errKeyUnsupported = errors.New("the kernel cannot use the key")

// enotsupp is the kernel's ENOTSUPP (524), which has no userspace name:
// what a libceph that predates the key type check answers for a type it
// does not know.
const enotsupp = syscall.Errno(524)

// keyRefused says why the keyring refused a ceph key of type typ with a
// secret of secretLen bytes, when the likely cause is an aes256k key (a
// 32-byte secret) that this kernel's libceph predates: Linux 7.0 and
// 6.18.66 have it; older kernels answer EINVAL (secret too big, dmesg says)
// or ENOTSUPP. Any other error is returned as it is.
func keyRefused(err error, typ, secretLen int) error {
	refused := errors.Is(err, syscall.EINVAL) || errors.Is(err, enotsupp)
	if !errors.Is(err, errAddKey) || !refused || (typ != rbdconn.KeyTypeAES256K && secretLen <= 16) {
		return err
	}
	return fmt.Errorf("%w (key type %s, a %d-byte secret): the kernel's libceph is likely too old for aes256k keys, "+
		"which it supports from Linux 7.0 and 6.18.66 on; for older kernels set the volumeprovider's --attachment-key-type=aes "+
		"(the monitors must allow aes: auth_allowed_ciphers); an attachment published before the flag keeps its aes256k key "+
		"until its user is recreated (ceph auth rm client.<user>; the next Publish makes it anew): %w",
		errKeyUnsupported, rbdconn.KeyTypeName(typ), secretLen, err)
}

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
		return fmt.Errorf("%w: %w", errAddKey, err)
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
