// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// errBusy: the device is open (remove_single_major answers EBUSY).
var errBusy = errors.New("krbdplugin: the device is open")

// mapSpec is one mapping to make. A read-write mapping is exclusive
// (krbd's exclusive option): it takes the image's exclusive lock when it
// is made and never gives it up on request, so a second read-write
// mapping of the image fails (EROFS) instead of fighting for the lock
// (design §4.24).
type mapSpec struct {
	Conn     rbdconn.Connection
	User     string // without "client."
	ReadOnly bool
	// HeldKey, when set, is the description of the held key (HoldKey) the
	// mapping uses instead of Conn.Key.
	HeldKey string
}

// String prints s without its key (rbdconn.Connection.String), as
// GoString (%#v) and LogValue do.
func (s mapSpec) String() string {
	return fmt.Sprintf("%s as %s, read-only %v", s.Conn, s.User, s.ReadOnly)
}

// GoString is String.
func (s mapSpec) GoString() string { return "krbdplugin.mapSpec{" + s.String() + "}" }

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
	// Exclusive: config_info's exclusive option.
	Exclusive bool
	// ClientAddr is the kernel client's entity address; ClientID its
	// global id (client<N>).
	ClientAddr, ClientID string
	// Dev is the block device's number, Size its size in bytes.
	Dev  uint64
	Size uint64
}

// matches reports whether m maps spec's image as spec's user, read-only
// as spec is.
func (m mapping) matches(s mapSpec) bool {
	return m.Pool == s.Conn.Pool && m.Namespace == s.Conn.Namespace && m.Image == s.Conn.Image && m.User == s.User && m.ReadOnly == s.ReadOnly
}

// clientIP is the address that m's client states.
func (m mapping) clientIP() (netip.Addr, error) {
	name, err := rbdconn.ClientName(m.ClientAddr)
	if err != nil {
		return netip.Addr{}, err
	}
	hostPort, _, _ := strings.Cut(name, "/")
	ap, err := netip.ParseAddrPort(hostPort)
	return ap.Addr(), err
}

// kernel maps and unmaps RBD images.
type kernel interface {
	// Map maps spec and returns the new device's id. The key reaches the
	// kernel through the keyring only.
	Map(ctx context.Context, spec mapSpec) (int, error)
	// Unmap removes mapping id: errBusy while it is open; an unknown id is
	// no error. While it finds it open it calls busy and tries again, for a while.
	Unmap(id int, busy func()) error
	// Mappings lists the host's mappings, by id.
	Mappings() ([]mapping, error)
	// ClientUsers are the users of the kernel's ceph clients, "" for one without:
	// also of a client whose mapping is off the list already. An error if one
	// cannot be read. A client is there once it has a session with the monitors.
	ClientUsers() ([]string, error)
	// Device is mapping id's block device.
	Device(id int) string
	// Probe asks Ceph for the header and a block of mapping id. errRefused: Ceph
	// said that the client is blocklisted. Any other error says nothing about the
	// client. It waits as long as there is no answer.
	Probe(id int) error
	// Flush has the kernel write back what it cached of the block device dev.
	Flush(dev string) error
	// HoldKey keeps a key (base64) in the kernel's keyring as desc (which
	// starts with heldKeyPrefix), for a later Map with HeldKey: a migration
	// target's key, until its Promote. The kernel keeps it across
	// restarts of the agent, and never gives it back (a ceph key cannot be
	// read). A held key of desc is replaced.
	HoldKey(desc, key string) error
	// DropKey drops the held key desc; none is no error.
	DropKey(desc string) error
	// HeldKeys returns the descriptions of the held keys.
	HeldKeys() ([]string, error)
}

// sysfsKernel is the kernel's rbd bus.
type sysfsKernel struct {
	bus     string // /sys/bus/rbd
	dev     string // /dev
	clients string // /sys/kernel/debug/ceph
	// mapTimeout bounds a mapping: the kernel's mount_timeout, and the
	// wait for its device.
	mapTimeout time.Duration
	// mknod makes a device node: unix.Mknod; tests replace it.
	mknod func(path string, mode uint32, dev uint64) error
	log   *slog.Logger

	// mu orders the lookups of a new mapping's device with the removals
	// of mappings and their nodes (findDevice).
	mu sync.Mutex
	// made are the mappings whose node awaitDevice made, by id. A restart
	// forgets them: their nodes stay after the unmap, and the next
	// mapping of the id uses its node (rbd's single major: an id's
	// major:minor does not change).
	made map[int]bool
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
// description, never the key. ip= is the address that the client states as its own.
// It is made up for the credential, and the monitors answer nobody who states
// another (rbdconn.Caps). The kernel binds no socket to it.
func addString(s mapSpec, key string, timeout time.Duration) (string, error) {
	mons, err := monAddrs(s.Conn.MonHost)
	if err != nil {
		return "", err
	}
	secs := max(int(math.Ceil(timeout.Seconds())), 1)
	opts := []string{"name=" + s.User, "key=" + key, "noshare", "ms_mode=prefer-crc", "mount_timeout=" + strconv.Itoa(secs)}
	if !s.Conn.Address.IsValid() {
		return "", errors.New("the credential has no address for its client")
	}
	ip := s.Conn.Address.String()
	if s.Conn.Address.Is6() {
		ip = "[" + ip + "]"
	}
	opts = append(opts, "ip="+ip)
	if s.Conn.FSID != "" {
		opts = append(opts, "fsid="+s.Conn.FSID)
	}
	if s.Conn.Namespace != "" {
		opts = append(opts, "_pool_ns="+s.Conn.Namespace)
	}
	if s.ReadOnly {
		opts = append(opts, "ro")
	} else {
		opts = append(opts, "exclusive")
	}
	return fmt.Sprintf("%s %s %s %s -", mons, strings.Join(opts, ","), s.Conn.Pool, s.Conn.Image), nil
}

func (k *sysfsKernel) Map(ctx context.Context, s mapSpec) (int, error) {
	start := time.Now()
	if s.HeldKey != "" {
		desc := s.HeldKey
		add, err := addString(s, desc, k.mapTimeout)
		if err != nil {
			return 0, err
		}
		if err := withHeldKey(desc, func() error {
			return os.WriteFile(filepath.Join(k.bus, "add_single_major"), []byte(add), 0)
		}); err != nil {
			return 0, fmt.Errorf("mapping %s as %s with its held key: %w", s.Conn.Handle(), s.User, err)
		}
		return k.awaitDevice(ctx, s, start.Add(k.mapTimeout))
	}
	secret, err := base64.StdEncoding.DecodeString(s.Conn.Key)
	if err != nil {
		return 0, fmt.Errorf("the key is not base64: %w", err)
	}
	// The key's type, read before withKey clears the secret, says why the
	// keyring may refuse it.
	typ, secretLen, _ := rbdconn.KeyType(secret)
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
		return 0, fmt.Errorf("mapping %s as %s: %w", s.Conn.Handle(), s.User, keyRefused(err, typ, secretLen))
	}
	return k.awaitDevice(ctx, s, start.Add(k.mapTimeout))
}

// awaitDevice returns the device id of spec's mapping: the mapping of this
// image by this user (one per attachment), whose device node exists.
//
// The kernel makes /dev/rbd<N> on a devtmpfs /dev before the write that maps
// returns (device_add waits for it; udev may then change its mode). So a node
// that is missing now never comes: /dev is no devtmpfs but a container's tmpfs,
// as in a kind node. awaitDevice makes it at once, as a live migration's guest
// waits for it, from sysfs's major:minor, mode 0600 (share then sets the
// group's), and Unmap removes it.
func (k *sysfsKernel) awaitDevice(ctx context.Context, s mapSpec, deadline time.Time) (int, error) {
	for {
		id, ok, err := k.findDevice(s)
		if err != nil {
			return 0, err
		}
		if ok {
			return id, nil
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

// findDevice returns the id of spec's mapping whose device node exists, or
// that it made the node of. It holds k.mu, as whoever removes such a node does.
func (k *sysfsKernel) findDevice(s mapSpec) (int, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	ms, err := k.Mappings()
	if err != nil {
		return 0, false, err
	}
	for _, m := range ms {
		if !m.matches(s) {
			continue
		}
		if _, err := os.Stat(k.Device(m.ID)); err == nil {
			return m.ID, true, nil
		}
		there, made, err := k.makeNode(m.ID)
		if err != nil {
			return 0, false, fmt.Errorf("making %s: %w", k.Device(m.ID), err)
		}
		if !there {
			continue
		}
		if made {
			k.log.Info("made the device node: /dev is no devtmpfs", "device", k.Device(m.ID))
		}
		return m.ID, true, nil
	}
	return 0, false, nil
}

// makeNode makes mapping id's block device node from sysfs's major:minor,
// mode 0600, and records it as made. A node that appears meanwhile (the
// kernel's or udev's: mknod's EEXIST) is used, and not recorded: made is
// false. One gone again by the stat after EEXIST (removed meanwhile) is
// not there yet: there is false, and the caller looks again. k.mu is held.
func (k *sysfsKernel) makeNode(id int) (there, made bool, err error) {
	dir := filepath.Join(k.bus, "devices", strconv.Itoa(id))
	num := func(f string) (uint32, error) {
		b, err := os.ReadFile(filepath.Join(dir, f))
		if err != nil {
			return 0, err
		}
		n, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 32)
		return uint32(n), err
	}
	major, err := num("major")
	if err != nil {
		return false, false, err
	}
	minor, err := num("minor")
	if err != nil {
		return false, false, err
	}
	switch err := k.mknod(k.Device(id), unix.S_IFBLK|0o600, unix.Mkdev(major, minor)); {
	case errors.Is(err, unix.EEXIST):
		switch _, err := os.Stat(k.Device(id)); {
		case errors.Is(err, os.ErrNotExist):
			return false, false, nil
		case err != nil:
			return false, false, err
		}
		return true, false, nil
	case err != nil:
		return false, false, err
	}
	if k.made == nil {
		k.made = map[int]bool{}
	}
	k.made[id] = true
	return true, true, nil
}

// busyGrace is how long Unmap retries a device that is open: udev opens a
// new device for a moment to probe it, and EBUSY then says nothing about
// the hypervisor.
const busyGrace = 3 * time.Second

// probeSize is what Probe reads: a multiple of every logical block size.
const probeSize = 4096

func (k *sysfsKernel) Probe(id int) error {
	// The header first: krbd reads a block that was never written from the image's
	// object map, and asks nobody.
	if err := probeAnswer(os.WriteFile(filepath.Join(k.bus, "devices", strconv.Itoa(id), "refresh"), []byte("1"), 0)); err != nil {
		return err
	}
	if err := k.readBlock(id); err != nil {
		return fmt.Errorf("a read of the device fails, though Ceph answers its client: %w", err)
	}
	return nil
}

// probeAnswer is what the refresh of a mapping's header says of its client. It
// fails with Ceph's own error, where the block layer makes an EIO of every one:
// ESHUTDOWN (EBLOCKLISTED) is what an OSD answers a blocklisted client, and
// nobody else. EPERM is not taken for an end: the provider may still correct the
// user's caps, as when the host's addresses changed.
func probeAnswer(refresh error) error {
	switch {
	case refresh == nil:
		return nil
	case errors.Is(refresh, unix.ESHUTDOWN):
		return fmt.Errorf("%w: %w", errRefused, refresh)
	}
	return fmt.Errorf("the image's header cannot be read, and Ceph does not say that the client is blocklisted: %w", refresh)
}

// readBlock reads mapping id's first block, past the page cache.
func (k *sysfsKernel) readBlock(id int) error {
	f, err := os.OpenFile(k.Device(id), os.O_RDONLY|unix.O_DIRECT, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	buf := make([]byte, 2*probeSize)
	at := int(-uintptr(unsafe.Pointer(&buf[0])) % probeSize) // O_DIRECT wants it aligned
	if _, err := unix.Pread(int(f.Fd()), buf[at:at+probeSize], 0); err != nil {
		return fmt.Errorf("reading %s: %w", k.Device(id), err)
	}
	return nil
}

func (k *sysfsKernel) Flush(dev string) error {
	f, err := os.Open(dev)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}

func (k *sysfsKernel) Unmap(id int, busy func()) error {
	deadline := time.Now().Add(busyGrace)
	for {
		err := k.remove(id)
		switch {
		case err == nil:
			return nil
		case !errors.Is(err, syscall.EBUSY):
			return err
		case time.Now().After(deadline):
			return errBusy
		}
		time.Sleep(50 * time.Millisecond)
		busy() // Last, before the host does anything again.
	}
}

// remove removes mapping id (gone already: no error), and before it the device
// node awaitDevice made for it: once the mapping is gone, the id, and the node,
// may be another's. Not under k.mu as a whole: the kernel waits here for Ceph, for
// as long as it takes, and the host's other volumes would wait with it.
func (k *sysfsKernel) remove(id int) error {
	made, err := k.removeNode(id)
	if err != nil {
		return err
	}
	err = os.WriteFile(filepath.Join(k.bus, "remove_single_major"), []byte(strconv.Itoa(id)), 0)
	if err == nil || errors.Is(err, syscall.ENOENT) {
		return nil
	}
	if made {
		k.mu.Lock()
		defer k.mu.Unlock()
		if _, _, merr := k.makeNode(id); merr != nil {
			return errors.Join(err, fmt.Errorf("making %s again: %w", k.Device(id), merr))
		}
	}
	return err
}

// removeNode removes mapping id's device node if awaitDevice made it.
func (k *sysfsKernel) removeNode(id int) (made bool, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.made[id] {
		return false, nil
	}
	if err := os.Remove(k.Device(id)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("removing the device node it made: %w", err)
	}
	delete(k.made, id)
	return true, nil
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
		m := mapping{ID: id, Pool: read("pool"), Namespace: read("pool_ns"), Image: read("name"), ClientAddr: read("client_addr"), ClientID: read("client_id")}
		m.User, m.ReadOnly, m.Exclusive = configInfo(read("config_info"))
		if maj, min := read("major"), read("minor"); maj != "" {
			m.Dev, _ = devOf(maj + ":" + min)
		}
		m.Size, _ = strconv.ParseUint(read("size"), 10, 64)
		if m.Pool == "" {
			continue // removed meanwhile
		}
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (k *sysfsKernel) ClientUsers() ([]string, error) {
	// One that comes or goes meanwhile fails the read.
	for try := 0; ; try++ {
		users, err := k.readClients()
		if err == nil || try == 20 {
			return users, err
		}
		time.Sleep(time.Millisecond)
	}
}

func (k *sysfsKernel) readClients() ([]string, error) {
	entries, err := os.ReadDir(k.clients)
	if err != nil {
		return nil, err
	}
	var users []string
	for _, e := range entries {
		// "name=<user>,secret=<hidden>,...".
		b, err := os.ReadFile(filepath.Join(k.clients, e.Name(), "client_options"))
		if err != nil {
			return nil, err
		}
		user := ""
		for _, o := range strings.Split(strings.TrimSpace(string(b)), ",") {
			if v, ok := strings.CutPrefix(o, "name="); ok {
				user = v
			}
		}
		users = append(users, user)
	}
	return users, nil
}

// configInfo returns the client name of a config_info ("<mons> <options>
// <pool> <image> <snap>", the add string as written): its name= option;
// whether it maps read-only: its ro or read_only option (the last of
// ro, read_only and rw wins, as in the kernel's parser); and whether it
// is exclusive: its exclusive option.
func configInfo(config string) (user string, readOnly, exclusive bool) {
	fields := strings.Fields(config)
	if len(fields) < 2 {
		return "", false, false
	}
	for _, o := range strings.Split(fields[1], ",") {
		switch o {
		case "ro", "read_only":
			readOnly = true
		case "rw", "read_write":
			readOnly = false
		case "exclusive":
			exclusive = true
		default:
			if v, ok := strings.CutPrefix(o, "name="); ok {
				user = v
			}
		}
	}
	return user, readOnly, exclusive
}
