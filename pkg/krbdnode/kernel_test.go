// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdnode

import (
	"strings"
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
	s := mapSpec{Conn: rbdconn.Connection{Pool: "rbd", Namespace: "vol1", Image: "disk", MonHost: "[v2:192.168.1.1:3300]", FSID: "f00", Key: "SECRET"}, User: "ecto-a"}
	got, err := addString(s, "ectobase:ecto-a:1", 30*time.Second)
	if want := "192.168.1.1:3300 name=ecto-a,key=ectobase:ecto-a:1,noshare,ms_mode=prefer-crc,mount_timeout=30,fsid=f00,_pool_ns=vol1 rbd disk -"; err != nil || got != want {
		t.Fatalf("addString = %q, %v; want %q", got, err, want)
	}
	s.ReadOnly = true
	if got, _ := addString(s, "k", 30*time.Second); got != "192.168.1.1:3300 name=ecto-a,key=k,noshare,ms_mode=prefer-crc,mount_timeout=30,fsid=f00,_pool_ns=vol1,ro rbd disk -" {
		t.Fatalf("read-only: %q", got)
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
	n, err := New(Options{StateDir: t.TempDir(), MapTimeout: 7 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if k, ok := n.k.(*sysfsKernel); !ok || k.mapTimeout != 7*time.Second {
		t.Fatalf("the kernel: %#v", n.k)
	}
}

func TestConfigInfo(t *testing.T) {
	for _, tt := range []struct {
		config, user string
		readOnly     bool
	}{
		// As the kernel shows it (verified on Linux 6.18): the add string.
		{"192.168.1.1:3300 name=ecto-a,key=client.ecto-a,ms_mode=crc,noshare,_pool_ns=vol1 rbd disk -", "ecto-a", false},
		{"192.168.1.1:3300 name=ecto-a,key=k,noshare,ms_mode=prefer-crc,mount_timeout=30,_pool_ns=vol1,ro rbd disk -", "ecto-a", true},
		{"192.168.1.1:3300 name=ecto-a,read_only rbd disk -", "ecto-a", true},
		{"192.168.1.1:3300 name=ecto-a,rw rbd disk -", "ecto-a", false},
		{"", "", false},
	} {
		user, ro := configInfo(tt.config)
		if user != tt.user || ro != tt.readOnly {
			t.Errorf("configInfo(%q) = %q, %v; want %q, %v", tt.config, user, ro, tt.user, tt.readOnly)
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
