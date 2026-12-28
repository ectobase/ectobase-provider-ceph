// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cephtest

import (
	"errors"
	"os"
	"strings"
	"testing"
)

// KernelKeys are the kernel's keys that the caller may see, each as the fields of
// its line in /proc/keys: id, flags, usage, timeout, perm, uid, gid, type, description.
//
// systemd-nspawn covers /proc/keys with an empty file. A container (nix/vmtest)
// reads that of the machine around it.
func KernelKeys() ([][]string, error) {
	b, err := os.ReadFile("/run/host/proc/keys")
	if errors.Is(err, os.ErrNotExist) {
		b, err = os.ReadFile("/proc/keys")
	}
	if err != nil {
		return nil, err
	}
	var keys [][]string
	for l := range strings.Lines(string(b)) {
		if f := strings.Fields(l); len(f) > 7 {
			keys = append(keys, f)
		}
	}
	return keys, nil
}

// LiveCephKeys are the keys of type "ceph" that are not invalidated. The type has no
// describe: such a key shows no description.
func LiveCephKeys(t testing.TB) []string {
	t.Helper()
	keys, err := KernelKeys()
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) == 0 {
		t.Fatal("the kernel shows no key at all, not even root's keyrings: this says nothing about Ceph's")
	}
	var out []string
	for _, f := range keys {
		if f[7] == "ceph" && !strings.ContainsRune(f[1], 'i') {
			out = append(out, strings.Join(f, " "))
		}
	}
	return out
}
