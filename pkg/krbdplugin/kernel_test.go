// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

func TestMonAddrs(t *testing.T) {
	for _, tt := range []struct{ in, want string }{
		{"[v2:192.168.1.1:3300]", "192.168.1.1:3300"},
		{"[v2:10.0.0.1:3300,v1:10.0.0.1:6789],[v2:10.0.0.2:3300,v1:10.0.0.2:6789]", "10.0.0.1:3300,10.0.0.2:3300"},
		{"v2:10.0.0.1:3300 v1:10.0.0.2:6789", "10.0.0.1:3300"},
		{"10.0.0.1,10.0.0.2:3300", "10.0.0.1,10.0.0.2:3300"},
		{"[v2:[2001:db8::1]:3300,v1:[2001:db8::1]:6789]", "[2001:db8::1]:3300"},
		{"[2001:db8::1]:3300", "[2001:db8::1]:3300"},
	} {
		got, err := monAddrs(tt.in)
		if err != nil || got != tt.want {
			t.Errorf("monAddrs(%q) = %q, %v; want %q", tt.in, got, err, tt.want)
		}
	}
	for _, bad := range []string{"", "[v1:10.0.0.1:6789]"} {
		if _, err := monAddrs(bad); err == nil {
			t.Errorf("monAddrs(%q) succeeded", bad)
		}
	}
}

func TestAddString(t *testing.T) {
	s := mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "vol1", Image: "disk", MonHost: "[v2:192.168.1.1:3300]", FSID: "f00", Key: "SECRET", Address: netip.MustParseAddr("241.2.3.4")}, User: "ecto-a"}
	got, err := addString(s, "ectobase:ecto-a:1", 30*time.Second)
	if want := "192.168.1.1:3300 name=ecto-a,key=ectobase:ecto-a:1,noshare,ms_mode=prefer-crc,mount_timeout=30,ip=241.2.3.4,fsid=f00,_pool_ns=vol1,exclusive rbd disk -"; err != nil || got != want {
		t.Fatalf("addString = %q, %v; want %q", got, err, want)
	}
	s.ReadOnly, s.Conn.Address = true, netip.MustParseAddr("100::1:2")
	if got, _ := addString(s, "k", 30*time.Second); got != "192.168.1.1:3300 name=ecto-a,key=k,noshare,ms_mode=prefer-crc,mount_timeout=30,ip=[100::1:2],fsid=f00,_pool_ns=vol1,ro rbd disk -" {
		t.Fatalf("read-only: %q", got)
	}
	// Without an address the monitors would not answer the client, and no block
	// would reach it by one.
	none := s
	none.Conn.Address = netip.Addr{}
	if got, err := addString(none, "k", 30*time.Second); err == nil {
		t.Fatalf("without an address: %q", got)
	}
	// The kernel's mount_timeout is in whole seconds, at least one.
	for d, want := range map[time.Duration]string{1500 * time.Millisecond: "mount_timeout=2,", 10 * time.Millisecond: "mount_timeout=1,"} {
		if got, _ := addString(s, "k", d); !strings.Contains(got, want) {
			t.Errorf("addString with a timeout of %v: %q, want %s", d, got, want)
		}
	}
}

// TestMapTimeout: the node's MapTimeout reaches the sysfs kernel.
func TestMapTimeout(t *testing.T) {
	n, err := New(Options{StateDir: t.TempDir(), RunDir: t.TempDir(), MapTimeout: 7 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	k, ok := n.k.(*sysfsKernel)
	if !ok {
		t.Fatalf("the kernel: %T", n.k)
	}
	if k.mapTimeout != 7*time.Second {
		t.Fatalf("the kernel's map timeout: %v, want 7s", k.mapTimeout)
	}
}

func TestConfigInfo(t *testing.T) {
	for _, tt := range []struct {
		config, user        string
		readOnly, exclusive bool
	}{
		// As the kernel shows it (verified on Linux 6.18): the add string.
		{"192.168.1.1:3300 name=ecto-a,key=client.ecto-a,ms_mode=crc,noshare,_pool_ns=vol1 rbd disk -", "ecto-a", false, false},
		{"192.168.1.1:3300 name=ecto-a,key=k,noshare,ms_mode=prefer-crc,mount_timeout=30,_pool_ns=vol1,exclusive rbd disk -", "ecto-a", false, true},
		{"192.168.1.1:3300 name=ecto-a,key=k,noshare,ms_mode=prefer-crc,mount_timeout=30,_pool_ns=vol1,ro rbd disk -", "ecto-a", true, false},
		{"192.168.1.1:3300 name=ecto-a,read_only rbd disk -", "ecto-a", true, false},
		{"192.168.1.1:3300 name=ecto-a,rw rbd disk -", "ecto-a", false, false},
		{"", "", false, false},
	} {
		user, ro, excl := configInfo(tt.config)
		if user != tt.user || ro != tt.readOnly || excl != tt.exclusive {
			t.Errorf("configInfo(%q) = %q, %v, %v; want %q, %v, %v", tt.config, user, ro, excl, tt.user, tt.readOnly, tt.exclusive)
		}
	}
}

func TestMappingMatches(t *testing.T) {
	s := mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "vol1", Image: "disk"}, User: "ecto-a"}
	m := mapping{Pool: "rbd", Namespace: "vol1", Image: "disk", User: "ecto-a"}
	if !m.matches(s) {
		t.Fatal("a read-write mapping does not match its spec")
	}
	s.ReadOnly = true
	if m.matches(s) {
		t.Fatal("a read-write mapping matches a read-only spec")
	}
	m.ReadOnly = true
	if !m.matches(s) {
		t.Fatal("a read-only mapping does not match its spec")
	}
}

// TestMapSpecRedactsKey: no fmt verb and no slog handler prints a
// mapSpec's key.
func TestMapSpecRedactsKey(t *testing.T) {
	s := mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "m", Key: "SECRETKEY"}, User: "ecto-a", ReadOnly: true}
	var logs bytes.Buffer
	slog.New(slog.NewJSONHandler(&logs, nil)).Info("x", "spec", s)
	slog.New(slog.NewTextHandler(&logs, nil)).Info("x", "spec", s)
	for _, out := range []string{fmt.Sprintf("%v %+v %#v %s", s, s, s, s), fmt.Sprintf("%v %+v %#v", &s, &s, &s), logs.String()} {
		if strings.Contains(out, "SECRETKEY") {
			t.Errorf("the key is printed: %s", out)
		}
		if !strings.Contains(out, "rbd/v/disk") || !strings.Contains(out, "ecto-a") {
			t.Errorf("the image or the user is not printed: %s", out)
		}
	}
}

// TestFakeMapRedactsKey: fmt does not call String on a value in an
// unexported field, so the fake's mapping (spec unexported) and the fake
// kernel (maps unexported) print themselves.
func TestFakeMapRedactsKey(t *testing.T) {
	k := newFakeKernel(t)
	s := mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "192.0.2.1:6789", Key: "SECRETKEY", Address: fakeAddress}, User: "ecto-a"}
	if _, err := k.Map(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	m := k.maps[0]
	for _, out := range []string{fmt.Sprintf("%v %+v %#v %s", m, m, m, m), fmt.Sprintf("%v %+v %#v", k, k, k), fmt.Sprintf("%v", []fakeMap{m})} {
		if strings.Contains(out, "SECRETKEY") {
			t.Errorf("the key is printed: %s", out)
		}
	}
}

// TestKeyRefused: the kernel's EINVAL (CEPH_MAX_KEY_LEN, 16 bytes before
// libceph knew aes256k) or ENOTSUPP (older: an unknown key type) for an
// aes256k key's add to the keyring says why; another key, errno or step
// is passed on as it is.
func TestKeyRefused(t *testing.T) {
	add := func(e error) error { return fmt.Errorf("%w: %w", errAddKey, e) }
	for _, tc := range []struct {
		name      string
		err       error
		typ, size int
		want      bool
	}{
		{"EINVAL, aes256k", add(syscall.EINVAL), rbdconn.KeyTypeAES256K, 32, true},
		{"ENOTSUPP, aes256k", add(enotsupp), rbdconn.KeyTypeAES256K, 32, true},
		{"EINVAL, a 32-byte secret", add(syscall.EINVAL), 9, 32, true},
		{"EINVAL, aes", add(syscall.EINVAL), rbdconn.KeyTypeAES, 16, false},
		{"EPERM, aes256k", add(syscall.EPERM), rbdconn.KeyTypeAES256K, 32, false},
		{"EINVAL of the add's write", &os.PathError{Op: "write", Path: "/sys/bus/rbd/add_single_major", Err: syscall.EINVAL}, rbdconn.KeyTypeAES256K, 32, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := keyRefused(tc.err, tc.typ, tc.size)
			if errors.Is(err, errKeyUnsupported) != tc.want {
				t.Fatalf("keyRefused = %v; want errKeyUnsupported %v", err, tc.want)
			}
			if !errors.Is(err, tc.err) {
				t.Fatalf("keyRefused = %v lost %v", err, tc.err)
			}
			if tc.want && (!strings.Contains(err.Error(), "--attachment-key-type=aes") || !strings.Contains(err.Error(), "aes256k") ||
				!strings.Contains(err.Error(), "until its user is deleted")) {
				t.Fatalf("keyRefused = %v; want the cause and the volumeprovider's flag named", err)
			}
		})
	}
}

func TestClientUsers(t *testing.T) {
	k := &sysfsKernel{clients: t.TempDir()}
	add := func(entry, options string) {
		t.Helper()
		dir := filepath.Join(k.clients, entry)
		if err := errors.Join(os.Mkdir(dir, 0o700), os.WriteFile(filepath.Join(dir, "client_options"), []byte(options), 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	add("fsid.client1", "name=ecto-att-1.2,secret=<hidden>,ms_mode=prefer-crc,noshare\n")
	add("fsid.client2", "ms_mode=crc\n")
	if users, err := k.ClientUsers(); err != nil || !slices.Equal(users, []string{"ecto-att-1.2", ""}) {
		t.Fatalf("ClientUsers = %q, %v", users, err)
	}
	if err := os.Mkdir(filepath.Join(k.clients, "fsid.client3"), 0o700); err != nil {
		t.Fatal(err)
	}
	if users, err := k.ClientUsers(); err == nil {
		t.Fatalf("a client without options is overlooked: %q", users)
	}
	k.clients = filepath.Join(k.clients, "none")
	if users, err := k.ClientUsers(); err == nil {
		t.Fatalf("without a list there are the clients %q", users)
	}
}
