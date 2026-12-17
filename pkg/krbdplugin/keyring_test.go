// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// requireKeyctl skips when the keyring syscalls are not allowed (a seccomp
// profile that blocks them).
func requireKeyctl(t *testing.T) {
	t.Helper()
	id, err := unix.AddKey("user", "ectobase-probe", []byte("x"), unix.KEY_SPEC_THREAD_KEYRING)
	if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EPERM) {
		t.Skipf("no keyring: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	_, _ = unix.KeyctlInt(unix.KEYCTL_INVALIDATE, id, 0, 0, 0)
}

// procKeyTimeout returns key id's timeout column in /proc/keys ("perm"
// for none).
func procKeyTimeout(id int) (string, bool) {
	b, err := os.ReadFile("/proc/keys")
	if err != nil {
		return "", false
	}
	hex := fmt.Sprintf("%08x", id)
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) > 3 && f[0] == hex {
			return f[3], true
		}
	}
	return "", false
}

// TestWithKeyOnOneThread: many concurrent withKeys, each yielding and
// sleeping while its key is added (a goroutine then moves between OS
// threads unless locked to one). Each sees its key in the thread keyring
// (as the kernel looks it up for the writing thread), with a timeout set,
// and the key is gone once withKey returns. The secret is cleared.
func TestWithKeyOnOneThread(t *testing.T) {
	requireKeyctl(t)
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	const n = 32
	var wg sync.WaitGroup
	errs := make(chan error, 3*n)
	ids := make(chan int, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			desc := "ectobase-test:" + strconv.Itoa(i) + ":" + strconv.FormatInt(time.Now().UnixNano(), 10)
			secret := []byte("0123456789abcdef")
			err := withKey(slog.New(slog.DiscardHandler), "user", desc, secret, 5*time.Second, func() error {
				for range 10 {
					runtime.Gosched()
					time.Sleep(time.Millisecond)
				}
				id, err := unix.KeyctlSearch(unix.KEY_SPEC_THREAD_KEYRING, "user", desc, 0)
				if err != nil {
					return fmt.Errorf("the key is not in this thread's keyring: %w", err)
				}
				ids <- id
				if to, ok := procKeyTimeout(id); !ok || to == "perm" {
					return fmt.Errorf("the key's timeout: %q, %v; want one", to, ok)
				}
				return nil
			})
			if err != nil {
				errs <- err
			}
			if !bytes.Equal(secret, make([]byte, len(secret))) {
				errs <- errors.New("the secret was not cleared")
			}
		}()
	}
	wg.Wait()
	close(errs)
	close(ids)
	for err := range errs {
		t.Error(err)
	}
	for id := range ids {
		if d, err := unix.KeyctlString(unix.KEYCTL_DESCRIBE, id); err == nil {
			t.Errorf("key %d stayed after withKey: %s", id, d)
		}
	}
}

func TestWithKeyRemovesTheKeyOnError(t *testing.T) {
	requireKeyctl(t)
	var id int
	want := errors.New("the write failed")
	err := withKey(slog.New(slog.DiscardHandler), "user", "ectobase-test:err", []byte("k"), 5*time.Second, func() error {
		id, _ = unix.KeyctlSearch(unix.KEY_SPEC_THREAD_KEYRING, "user", "ectobase-test:err", 0)
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("withKey = %v, want %v", err, want)
	}
	if id == 0 {
		t.Fatal("the key was not in the thread keyring")
	}
	if _, err := unix.KeyctlString(unix.KEYCTL_DESCRIBE, id); err == nil {
		t.Fatal("the key stayed")
	}
}
