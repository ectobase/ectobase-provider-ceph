// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

func TestWriteFilesAndArgs(t *testing.T) {
	dir := filepath.Join(shortDir(t), "att-1")
	const key = "AQBsecretsecretsecretsecretsecretsecret=="
	c := rbdconn.Connection{Pool: "rbd", Namespace: "vol-1", Image: "disk", MonHost: "[v2:127.0.0.1:3300]", FSID: "fsid-1", Key: key}
	// A leftover temporary keyring of a wider mode is not reused.
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, keyringFile+".tmp"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeFiles(&Options{}, dir, "att-1", c); err != nil {
		t.Fatal(err)
	}
	for f, want := range map[string]string{
		keyringFile: "[client.ecto-att-1]\n\tkey = " + key + "\n",
		confFile:    "keyring = " + filepath.Join(dir, keyringFile) + "\nrbd_blocklist_on_break_lock = false\n",
	} {
		p := filepath.Join(dir, f)
		fi, err := os.Stat(p)
		if err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v, want mode 0600", f, err)
		}
		b, _ := os.ReadFile(p)
		if !strings.Contains(string(b), want) {
			t.Fatalf("%s is %q, want it to contain %q", f, b, want)
		}
	}
	if fi, err := os.Stat(dir); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("the staging directory: %v, want mode 0700", err)
	}

	args := strings.Join(daemonArgs(dir, "att-1", c), " ")
	for _, want := range []string{
		"driver=rbd,", "pool=rbd,", "namespace=vol-1,", "image=disk,", "user=ecto-att-1,",
		"conf=" + filepath.Join(dir, confFile),
		"type=vhost-user-blk,", "addr.path=" + filepath.Join(dir, socketFile) + ",", "writable=on",
	} {
		if !strings.Contains(args, want) {
			t.Fatalf("the daemon's arguments %q lack %q", args, want)
		}
	}
	// The key goes through the keyring file, never the command line, which
	// every local user can read.
	if strings.Contains(args, key) {
		t.Fatal("the daemon's arguments carry the key")
	}
	if got := qemuOpt("a,b"); got != "a,,b" {
		t.Fatalf("qemuOpt(a,b) = %q", got)
	}
}

func TestOptionsDefaults(t *testing.T) {
	if err := (&Options{}).complete(); err == nil {
		t.Fatal("Options without a StateDir completed")
	}
	o := Options{StateDir: "rel"}
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(o.StateDir) || o.QemuStorageDaemon != "qemu-storage-daemon" ||
		o.StartTimeout != DefaultStartTimeout || o.StopTimeout != DefaultStopTimeout || o.Log == nil {
		t.Fatalf("completed options %+v", o)
	}
}

// TestWriteFilesCreatesTheDirectory: the staging directory writeFiles
// creates is 0700, the agent's alone, whatever the umask.
func TestWriteFilesCreatesTheDirectory(t *testing.T) {
	dir := filepath.Join(shortDir(t), "att-1")
	old := syscall.Umask(0)
	defer syscall.Umask(old)
	c := rbdconn.Connection{Pool: "rbd", Namespace: "vol-1", Image: "disk", MonHost: "m", FSID: "f", Key: "k"}
	if err := writeFiles(&Options{}, dir, "att-1", c); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(dir); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("the staging directory: %v, %v; want mode 0700", fi.Mode().Perm(), err)
	}
}
