// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"strings"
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
		"(the monitors must allow aes: auth_allowed_ciphers); an attachment authorized before the flag keeps its aes256k key "+
		"until its user is deleted (ceph auth rm client.<user>; the next AuthorizeHost issues a new one): %w",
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

// Held keys. A migration target's staging maps read-only, and its
// Promote maps the image again, read-write, once the backend granted its
// user write authority (design §4.24). PromoteRequest carries no
// credential, and the agent writes none to disk; so Stage holds the
// target's key in the kernel, in root's user keyring (@u), until the
// Promote, the Unstage or a reboot, under
// heldKeyPrefix+<the plugin's scope>:<attachment> (Plugin.heldKey). A ceph
// key cannot be read back (its key type has no read), only used: by a
// mapping that names it. @u outlives the agent, so a restarted agent
// still promotes. A held key is reached as its possessor through @u (a
// special keyring is looked up possessed), linked into the calling
// thread's keyring for the write that uses it, or for its invalidation.

// heldKeyPrefix starts the description of a held key.
const heldKeyPrefix = "ectobase:hold:"

// errNoHeldKey: no key is held for the user.
var errNoHeldKey = errors.New("no key is held for the attachment (the host rebooted, or the staging was not a migration target's)")

func (k *sysfsKernel) HoldKey(desc, key string) error {
	secret, err := base64.StdEncoding.DecodeString(key)
	if err != nil {
		return fmt.Errorf("the key is not base64: %w", err)
	}
	typ, secretLen, _ := rbdconn.KeyType(secret)
	_, err = unix.AddKey("ceph", desc, secret, unix.KEY_SPEC_USER_KEYRING)
	clear(secret)
	if err != nil {
		return fmt.Errorf("holding key %s: %w", desc, keyRefused(fmt.Errorf("%w: %w", errAddKey, err), typ, secretLen))
	}
	return nil
}

// withHeldKey runs fn with the held key desc linked into the calling
// thread's keyring, where the kernel looks a mapping's key up, and
// unlinks it when fn returns.
func withHeldKey(desc string, fn func() error) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	id, err := unix.KeyctlSearch(unix.KEY_SPEC_USER_KEYRING, "ceph", desc, unix.KEY_SPEC_THREAD_KEYRING)
	if errors.Is(err, unix.ENOKEY) {
		return errNoHeldKey
	}
	if err != nil {
		return fmt.Errorf("looking the held key up: %w", err)
	}
	defer func() { _, _ = unix.KeyctlInt(unix.KEYCTL_UNLINK, id, unix.KEY_SPEC_THREAD_KEYRING, 0, 0) }()
	return fn()
}

func (k *sysfsKernel) DropKey(desc string) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	for {
		// Linked into the thread's keyring: possessed, so it can be
		// invalidated. The loop drops a duplicate, should there be one.
		id, err := unix.KeyctlSearch(unix.KEY_SPEC_USER_KEYRING, "ceph", desc, unix.KEY_SPEC_THREAD_KEYRING)
		if errors.Is(err, unix.ENOKEY) || errors.Is(err, unix.EKEYREVOKED) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("looking the held key %s up: %w", desc, err)
		}
		if _, err := unix.KeyctlInt(unix.KEYCTL_INVALIDATE, id, 0, 0, 0); err != nil {
			return fmt.Errorf("dropping the held key %s: %w", desc, err)
		}
		_, _ = unix.KeyctlInt(unix.KEYCTL_UNLINK, id, unix.KEY_SPEC_THREAD_KEYRING, 0, 0)
	}
}

func (k *sysfsKernel) HeldKeys() ([]string, error) {
	buf := make([]byte, 4096)
	for {
		n, err := unix.KeyctlBuffer(unix.KEYCTL_READ, unix.KEY_SPEC_USER_KEYRING, buf, 0)
		if err != nil {
			return nil, fmt.Errorf("listing the user keyring: %w", err)
		}
		if n <= len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, n)
	}
	var users []string
	for i := 0; i+4 <= len(buf); i += 4 {
		id := int(int32(binary.NativeEndian.Uint32(buf[i:])))
		d, err := unix.KeyctlString(unix.KEYCTL_DESCRIBE, id)
		if err != nil {
			continue // gone meanwhile, or not ours to view
		}
		// type;uid;gid;perm;description
		f := strings.SplitN(d, ";", 5)
		if len(f) == 5 && f[0] == "ceph" {
			if strings.HasPrefix(f[4], heldKeyPrefix) {
				users = append(users, f[4])
			}
		}
	}
	return users, nil
}
