// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdnode

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// errBusy: the device is open (remove_single_major answers EBUSY).
var errBusy = errors.New("krbdnode: the device is open")

// mapSpec is one mapping to make.
type mapSpec struct {
	Conn     rbdconn.Connection
	User     string // without "client."
	ReadOnly bool
}

// String prints s without its key (rbdconn.Connection.String), as
// GoString (%#v) and LogValue do.
func (s mapSpec) String() string {
	return fmt.Sprintf("%s as %s, read-only %v", s.Conn, s.User, s.ReadOnly)
}

// GoString is String.
func (s mapSpec) GoString() string { return "krbdnode.mapSpec{" + s.String() + "}" }

// LogValue is s without its key.
func (s mapSpec) LogValue() slog.Value {
	return slog.GroupValue(slog.Any("conn", s.Conn), slog.String("user", s.User), slog.Bool("readOnly", s.ReadOnly))
}

// mapping is a krbd mapping as sysfs shows it.
type mapping struct {
	ID        int
	Pool      string
	Namespace string
	Image     string
	// User is the client name of config_info's name= option, without
	// "client.".
	User string
	// ReadOnly: config_info's ro (or read_only) option.
	ReadOnly bool
	// ClientAddr is the kernel client's entity address.
	ClientAddr string
}

// matches reports whether m maps spec's image as spec's user, read-only
// as spec is.
func (m mapping) matches(s mapSpec) bool {
	return m.Pool == s.Conn.Pool && m.Namespace == s.Conn.Namespace && m.Image == s.Conn.Image && m.User == s.User && m.ReadOnly == s.ReadOnly
}

// kernel maps and unmaps RBD images.
type kernel interface {
	// Map maps spec and returns the new device's id. The key reaches the
	// kernel through the keyring only.
	Map(ctx context.Context, spec mapSpec) (int, error)
	// Unmap removes mapping id: errBusy while it is open; an unknown id is
	// no error.
	Unmap(id int) error
	// Mappings lists the host's mappings, by id.
	Mappings() ([]mapping, error)
	// Device is mapping id's block device.
	Device(id int) string
}

// sysfsKernel is the kernel's rbd bus.
type sysfsKernel struct {
	bus string // /sys/bus/rbd
	dev string // /dev
	// mapTimeout bounds a mapping: the kernel's mount_timeout, and the
	// wait for its device.
	mapTimeout time.Duration
	log        *slog.Logger
}

func (k *sysfsKernel) Device(id int) string { return filepath.Join(k.dev, "rbd"+strconv.Itoa(id)) }

// keyName is the keyring description of a mapping's key: unique per call.
func keyName(user string) string {
	return fmt.Sprintf("ectobase:%s:%d", user, time.Now().UnixNano())
}

// monAddrs turns a ceph.conf mon_host into the kernel's mon list for
// msgr2: each monitor's v2 address ("ip:port", "[ip6]:port"), comma
// separated. Addresses without a protocol are taken as they are (the
// kernel's msgr2 default port is 3300); v1-only monitors are left out.
func monAddrs(monHost string) (string, error) {
	var out []string
	for _, group := range splitTop(monHost) {
		if strings.HasPrefix(group, "[") && strings.HasSuffix(group, "]") && isAddrvec(group[1:len(group)-1]) {
			for _, a := range strings.Split(group[1:len(group)-1], ",") {
				if v, ok := strings.CutPrefix(strings.TrimSpace(a), "v2:"); ok {
					out = append(out, v)
				}
			}
			continue
		}
		switch {
		case strings.HasPrefix(group, "v2:"):
			out = append(out, strings.TrimPrefix(group, "v2:"))
		case strings.HasPrefix(group, "v1:"):
		default:
			out = append(out, group)
		}
	}
	if len(out) == 0 {
		return "", fmt.Errorf("mon_host %q names no msgr2 monitor", monHost)
	}
	return strings.Join(out, ","), nil
}

// isAddrvec reports whether s, a bracket's content, is an addrvec
// ("v2:…,v1:…") rather than an IPv6 address.
func isAddrvec(s string) bool {
	return strings.HasPrefix(s, "v1:") || strings.HasPrefix(s, "v2:") || strings.HasPrefix(s, "any:")
}

// splitTop splits s on commas and spaces outside brackets.
func splitTop(s string) []string {
	var out []string
	depth, start := 0, 0
	flush := func(i int) {
		if f := strings.TrimSpace(s[start:i]); f != "" {
			out = append(out, f)
		}
		start = i + 1
	}
	for i, r := range s {
		switch r {
		case '[':
			depth++
		case ']':
			depth--
		case ',', ' ', ';':
			if depth == 0 {
				flush(i)
			}
		}
	}
	flush(len(s))
	return out
}

// addString is what add_single_major takes: "<mons> <options> <pool>
// <image> <snap>". The options name the user and the key's keyring
// description, never the key.
func addString(s mapSpec, key string, timeout time.Duration) (string, error) {
	mons, err := monAddrs(s.Conn.MonHost)
	if err != nil {
		return "", err
	}
	secs := max(int(math.Ceil(timeout.Seconds())), 1)
	opts := []string{"name=" + s.User, "key=" + key, "noshare", "ms_mode=prefer-crc", "mount_timeout=" + strconv.Itoa(secs)}
	if s.Conn.FSID != "" {
		opts = append(opts, "fsid="+s.Conn.FSID)
	}
	if s.Conn.Namespace != "" {
		opts = append(opts, "_pool_ns="+s.Conn.Namespace)
	}
	if s.ReadOnly {
		opts = append(opts, "ro")
	}
	return fmt.Sprintf("%s %s %s %s -", mons, strings.Join(opts, ","), s.Conn.Pool, s.Conn.Image), nil
}

func (k *sysfsKernel) Map(ctx context.Context, s mapSpec) (int, error) {
	start := time.Now()
	secret, err := base64.StdEncoding.DecodeString(s.Conn.Key)
	if err != nil {
		return 0, fmt.Errorf("the key is not base64: %w", err)
	}
	name := keyName(s.User)
	add, err := addString(s, name, k.mapTimeout)
	if err != nil {
		return 0, err
	}
	// The key is in the writing thread's keyring for the write only: the
	// kernel client copies it while it parses the options.
	err = withKey(k.log, "ceph", name, secret, keyTTL, func() error {
		return os.WriteFile(filepath.Join(k.bus, "add_single_major"), []byte(add), 0)
	})
	if err != nil {
		return 0, fmt.Errorf("mapping %s as %s: %w", s.Conn.Handle(), s.User, err)
	}
	// The device id: the mapping of this image by this user (one per
	// attachment), whose device node exists.
	deadline := start.Add(k.mapTimeout)
	for {
		ms, err := k.Mappings()
		if err != nil {
			return 0, err
		}
		for _, m := range ms {
			if m.matches(s) {
				if _, err := os.Stat(k.Device(m.ID)); err == nil {
					return m.ID, nil
				}
			}
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("mapped %s, but its device did not appear", s.Conn.Handle())
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// busyGrace is how long Unmap retries a device that is open: udev opens a
// new device for a moment to probe it, and EBUSY then says nothing about
// the hypervisor.
const busyGrace = 3 * time.Second

func (k *sysfsKernel) Unmap(id int) error {
	deadline := time.Now().Add(busyGrace)
	for {
		err := os.WriteFile(filepath.Join(k.bus, "remove_single_major"), []byte(strconv.Itoa(id)), 0)
		switch {
		case errors.Is(err, syscall.ENOENT):
			return nil
		case !errors.Is(err, syscall.EBUSY):
			return err
		case time.Now().After(deadline):
			return errBusy
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (k *sysfsKernel) Mappings() ([]mapping, error) {
	entries, err := os.ReadDir(filepath.Join(k.bus, "devices"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []mapping
	for _, e := range entries {
		id, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		dir := filepath.Join(k.bus, "devices", e.Name())
		read := func(f string) string {
			b, _ := os.ReadFile(filepath.Join(dir, f))
			return strings.TrimSpace(string(b))
		}
		m := mapping{ID: id, Pool: read("pool"), Namespace: read("pool_ns"), Image: read("name"), ClientAddr: read("client_addr")}
		m.User, m.ReadOnly = configInfo(read("config_info"))
		if m.Pool == "" {
			continue // removed meanwhile
		}
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// configInfo returns the client name of a config_info ("<mons> <options>
// <pool> <image> <snap>", the add string as written): its name= option;
// and whether it maps read-only: its ro or read_only option (the last of
// ro, read_only and rw wins, as in the kernel's parser).
func configInfo(config string) (user string, readOnly bool) {
	fields := strings.Fields(config)
	if len(fields) < 2 {
		return "", false
	}
	for _, o := range strings.Split(fields[1], ",") {
		switch o {
		case "ro", "read_only":
			readOnly = true
		case "rw", "read_write":
			readOnly = false
		default:
			if v, ok := strings.CutPrefix(o, "name="); ok {
				user = v
			}
		}
	}
	return user, readOnly
}
