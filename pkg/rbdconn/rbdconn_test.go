// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdconn_test

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/netip"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

func TestConnectionRoundTrip(t *testing.T) {
	c := rbdconn.Connection{Pool: "rbd", Namespace: "vol-1", Image: "disk", MonHost: "[v2:10.0.0.1:3300]", FSID: "f5c9", User: "ecto-att.1", Key: "AQBk", Address: netip.MustParseAddr("100::7")}
	want := &corev1alpha1.VolumeConnection{
		Driver:     "ceph-rbd",
		Handle:     "rbd/vol-1/disk",
		Attributes: map[string]string{"mon_host": "[v2:10.0.0.1:3300]", "cluster_fsid": "f5c9"},
		Credential: []byte("ecto-att.1:AQBk:100::7"),
	}
	if got := c.Proto(); !proto.Equal(got, want) {
		t.Fatalf("Proto() = %v, want %v", got, want)
	}
	back, err := rbdconn.Parse(want)
	if err != nil {
		t.Fatal(err)
	}
	if back != c {
		t.Fatalf("Parse = %s, mon_host %s, fsid %s, key matches %v; want %s, %s, %s", back.Handle(), back.MonHost, back.FSID, back.Key == c.Key, c.Handle(), c.MonHost, c.FSID)
	}
}

func TestParseRejects(t *testing.T) {
	good := func() *corev1alpha1.VolumeConnection {
		return rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "m", FSID: "f", User: "ecto-att.1", Key: "SECRETKEY", Address: netip.MustParseAddr("240.1.2.3")}.Proto()
	}
	cases := map[string]func(*corev1alpha1.VolumeConnection){
		"another driver":          func(c *corev1alpha1.VolumeConnection) { c.Driver = "nvme-of" },
		"a handle of two parts":   func(c *corev1alpha1.VolumeConnection) { c.Handle = "rbd/disk" },
		"an empty handle part":    func(c *corev1alpha1.VolumeConnection) { c.Handle = "rbd//disk" },
		"no mon_host":             func(c *corev1alpha1.VolumeConnection) { delete(c.Attributes, "mon_host") },
		"no credential":           func(c *corev1alpha1.VolumeConnection) { c.Credential = nil },
		"a credential of no user": func(c *corev1alpha1.VolumeConnection) { c.Credential = []byte("SECRETKEY") },
		"a credential of no key":  func(c *corev1alpha1.VolumeConnection) { c.Credential = []byte("ecto-att.1::240.1.2.3") },
		"no address":              func(c *corev1alpha1.VolumeConnection) { c.Credential = []byte("ecto-att.1:SECRETKEY") },
		"no such address":         func(c *corev1alpha1.VolumeConnection) { c.Credential = []byte("ecto-att.1:SECRETKEY:240.1.2") },
		"a line break in a value": func(c *corev1alpha1.VolumeConnection) { c.Attributes["mon_host"] = "m\nkeyring = /etc/shadow" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := good()
			mutate(c)
			_, err := rbdconn.Parse(c)
			if err == nil {
				t.Fatal("Parse accepted it")
			}
			if strings.Contains(err.Error(), "SECRETKEY") {
				t.Fatalf("the error echoes the credential: %v", err)
			}
		})
	}
	if _, err := rbdconn.Parse(nil); err == nil {
		t.Fatal("Parse(nil) succeeded")
	}
}

// TestParseWithoutKey: a stored connection, its credential removed, still
// names its image; every other check holds.
func TestParseWithoutKey(t *testing.T) {
	address := netip.MustParseAddr("100::7")
	c := rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "m", FSID: "f", User: "ecto-att.1", Key: "SECRETKEY", Address: address}.Proto()
	c.Credential = rbdconn.WithoutKey(c.Credential)
	if strings.Contains(string(c.Credential), "SECRETKEY") || rbdconn.WithoutKey([]byte("SECRETKEY")) != nil || rbdconn.WithoutKey([]byte("u:SECRETKEY")) != nil {
		t.Fatal("WithoutKey keeps what may be a key")
	}
	got, err := rbdconn.ParseWithoutKey(c)
	if err != nil || got.User != "ecto-att.1" || got.Handle() != "rbd/v/disk" || got.MonHost != "m" || got.FSID != "f" || got.Key != "" || got.Address != address {
		t.Fatalf("ParseWithoutKey = %s (mon_host %s, fsid %s, key set %v), %v", got.Handle(), got.MonHost, got.FSID, got.Key != "", err)
	}
	c.Handle = "rbd/disk"
	if _, err := rbdconn.ParseWithoutKey(c); err == nil {
		t.Fatal("ParseWithoutKey accepted a handle of two parts")
	}
	c = rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "m\nx"}.Proto()
	if _, err := rbdconn.ParseWithoutKey(c); err == nil {
		t.Fatal("ParseWithoutKey accepted a line break")
	}
}

func TestIDsAndUsers(t *testing.T) {
	for _, id := range []string{"vol-0a1b2c3d4e5f", "5f1e8a6c-4d7b-4f6e-9a3c-2b1d0e9f8a7c", "a", "A.b_c-d"} {
		if !rbdconn.ValidID(id) {
			t.Errorf("ValidID(%q) = false", id)
		}
	}
	for _, id := range []string{"", "-a", ".a", "a/b", "a b", "a,b", "a:b", strings.Repeat("a", 64)} {
		if rbdconn.ValidID(id) {
			t.Errorf("ValidID(%q) = true", id)
		}
	}
	if got := rbdconn.User("att-1", 3); got != "ecto-att-1.3" {
		t.Fatalf("User = %q, want ecto-att-1.3", got)
	}
	for _, id := range []string{"att-1", "a.b.2"} {
		if got, ok := rbdconn.AttachmentOf("client." + rbdconn.User(id, 12)); !ok || got != id {
			t.Fatalf("AttachmentOf(User(%q, 12)) = %q, %v", id, got, ok)
		}
	}
	for _, e := range []string{"client.admin", "client.ecto-", "mgr.x", "ecto-att-1.1", "client.ecto-att-1", "client.ecto-att.0", "client.ecto-.1", "client.ecto-att.x"} {
		if _, ok := rbdconn.AttachmentOf(e); ok {
			t.Errorf("AttachmentOf(%q) matched", e)
		}
	}
}

// scope is a host at 192.0.2.7 and 2001:db8::7, under the address 240.1.2.3.
var scope = rbdconn.Scope{Client: netip.MustParseAddr("240.1.2.3"), Networks: []string{"192.0.2.7/32", "2001:db8::7/128"}}

// TestExcludedCaps: one read-only call on one object, from the host's addresses.
func TestExcludedCaps(t *testing.T) {
	mon, osd := rbdconn.ExcludedCaps("volumes", "vol-1", "1a2b3c", rbdconn.Scope{Client: scope.Client, Networks: scope.Networks[:1]})
	if mon != "allow r network 240.1.2.3/32" || osd != "allow pool=volumes namespace=vol-1 object_prefix rbd_header.1a2b3c class rbd get_size network 192.0.2.7/32" {
		t.Fatalf("mon %q, osd %q", mon, osd)
	}
	if !rbdconn.CapsOn(osd, "volumes", "vol-1") || rbdconn.CapsOn(osd, "volumes", "vol-2") || !rbdconn.CapsExcluded(osd) {
		t.Fatal("the excluded user is not known as the volume's")
	}
	for _, readOnly := range []bool{false, true} {
		if _, osd := rbdconn.Caps("volumes", "vol-1", "disk", "1a2b3c", rbdconn.Scope{}, readOnly); rbdconn.CapsExcluded(osd) {
			t.Fatalf("the caps of an attachment, read-only %v, pass as an excluded one's", readOnly)
		}
	}
}

func TestCaps(t *testing.T) {
	mon, osd := rbdconn.Caps("volumes", "vol-1", "disk", "1a2b3c", rbdconn.Scope{}, false)
	if mon != "allow r" {
		t.Fatalf("mon caps %q", mon)
	}
	want := `allow pool=volumes namespace="" object_prefix rbd_info class rbd metadata_list, ` +
		"allow r class-read pool=volumes namespace=vol-1 object_prefix rbd_directory, " +
		"allow r class-read pool=volumes namespace=vol-1 object_prefix rbd_id.disk, " +
		"allow rwx pool=volumes namespace=vol-1 object_prefix rbd_header.1a2b3c, " +
		"allow rwx pool=volumes namespace=vol-1 object_prefix rbd_data.1a2b3c., " +
		"allow rwx pool=volumes namespace=vol-1 object_prefix rbd_object_map.1a2b3c"
	if osd != want {
		t.Fatalf("osd caps\n%s\nwant\n%s", osd, want)
	}
	_, ro := rbdconn.Caps("volumes", "vol-1", "disk", "1a2b3c", rbdconn.Scope{}, true)
	if strings.Contains(ro, "rw") {
		t.Fatalf("read-only osd caps grant writes: %s", ro)
	}
	for ns, on := range map[string]bool{"vol-1": true, "vol-": false, "vol-10": false, "": false} {
		if got := rbdconn.CapsOn(osd, "volumes", ns); got != on {
			t.Errorf("CapsOn(%q) = %v, want %v", ns, got, on)
		}
	}
	if rbdconn.CapsOn(osd, "other", "vol-1") {
		t.Error("CapsOn names another pool")
	}

	// The monitors' names the address that the client states; the OSDs' each name a
	// network, for each network.
	mon, osd = rbdconn.Caps("volumes", "vol-1", "disk", "1a2b3c", scope, false)
	if mon != "allow r network 240.1.2.3/32" {
		t.Fatalf("scoped mon caps %q", mon)
	}
	grants := strings.Split(osd, ", ")
	if len(grants) != 12 {
		t.Fatalf("%d scoped osd grants, want 6 per network: %s", len(grants), osd)
	}
	for i, g := range grants {
		if want := " network " + scope.Networks[i/6]; !strings.HasSuffix(g, want) {
			t.Errorf("grant %q, want it to end in %q", g, want)
		}
	}
	if !rbdconn.CapsOn(osd, "volumes", "vol-1") {
		t.Error("CapsOn does not see scoped caps")
	}
}

// TestConnectionRedactsKey: no fmt verb and no slog handler prints the
// key, of a Connection or of a struct holding one.
func TestConnectionRedactsKey(t *testing.T) {
	c := rbdconn.Connection{Pool: "rbd", Namespace: "v", Image: "disk", MonHost: "m", FSID: "f", User: "ecto-att.1", Key: "SECRETKEY"}
	holder := struct{ Conn rbdconn.Connection }{c}
	var logs bytes.Buffer
	slog.New(slog.NewJSONHandler(&logs, nil)).Info("x", "conn", c)
	slog.New(slog.NewTextHandler(&logs, nil)).Info("x", "conn", c)
	for _, s := range []string{
		fmt.Sprintf("%v %+v %#v %s %q", c, c, c, c, c),
		fmt.Sprintf("%v %+v %#v", &c, &c, &c),
		fmt.Sprintf("%v %+v %#v", holder, holder, holder),
		logs.String(),
	} {
		if strings.Contains(s, "SECRETKEY") {
			t.Errorf("the key is printed: %s", s)
		}
		if !strings.Contains(s, "rbd/v/disk") {
			t.Errorf("the handle is not printed: %s", s)
		}
	}
}

// TestKeyType reads the type and secret length of keys ceph-authtool made
// (--gen-print-key, and --key-type aes), and refuses what is no key.
func TestKeyType(t *testing.T) {
	for _, tc := range []struct {
		key       string
		typ, size int
	}{
		{"AgBBfCNrN0V2NSAAZaYBuqkMTrRirQfW3PnrO5AqEBzAEdos2V4uJQvuq1Y=", rbdconn.KeyTypeAES256K, 32},
		{"AQBBfCNrbdfjNRAAy8HUjLNoSPOgYxEWQ76+nA==", rbdconn.KeyTypeAES, 16},
	} {
		raw, err := base64.StdEncoding.DecodeString(tc.key)
		if err != nil {
			t.Fatal(err)
		}
		typ, size, ok := rbdconn.KeyType(raw)
		if !ok || typ != tc.typ || size != tc.size {
			t.Errorf("KeyType(%s) = %d, %d, %v; want %d, %d", tc.key[:4], typ, size, ok, tc.typ, tc.size)
		}
	}
	for _, raw := range [][]byte{nil, {1, 0}, make([]byte, 11)} {
		if _, _, ok := rbdconn.KeyType(raw); ok {
			t.Errorf("KeyType(%v) read a key", raw)
		}
	}
	if rbdconn.KeyTypeName(rbdconn.KeyTypeAES) != "aes" || rbdconn.KeyTypeName(rbdconn.KeyTypeAES256K) != "aes256k" || rbdconn.KeyTypeName(7) != "7" {
		t.Error("KeyTypeName")
	}
}
