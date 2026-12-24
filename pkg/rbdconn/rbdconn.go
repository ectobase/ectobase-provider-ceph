// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package rbdconn is the ceph-rbd VolumeConnection rbdruntime publishes and
// krbdplugin stages (spec §3, §11): driver "ceph-rbd", handle
// <pool>/<namespace>/<image>, attributes mon_host and cluster_fsid, and as the
// credential the attachment's cephx user, its key, and the address that its
// clients state.
package rbdconn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"regexp"
	"strconv"
	"strings"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

const (
	// Driver is the VolumeConnection driver.
	Driver = "ceph-rbd"
	// AttrMonHost is the attribute with the cluster's mon_host.
	AttrMonHost = "mon_host"
	// AttrClusterFSID is the attribute with the cluster's fsid.
	AttrClusterFSID = "cluster_fsid"

	userPrefix = "ecto-"
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// ValidID reports whether id can name a volume or an attachment: it becomes
// an RBD namespace, part of a cephx user name and a directory name.
func ValidID(id string) bool { return idPattern.MatchString(id) }

// User is attachment id's cephx user number serial, without "client.":
// ecto-<id>.<serial>. Every credential an attachment ever gets has a user
// of its own: the monitors look the caps of a ticket's renewal up by the
// user's name, so a client of a revoked credential would live on in a user
// made anew under the same name.
func User(attachmentID string, serial int64) string {
	return userPrefix + attachmentID + "." + strconv.FormatInt(serial, 10)
}

// AttachmentOf returns the attachment id of a cephx entity name
// ("client.ecto-<id>.<serial>"), and false for any other entity.
func AttachmentOf(entity string) (string, bool) {
	user, ok := strings.CutPrefix(entity, "client.")
	if !ok {
		return "", false
	}
	return AttachmentOfUser(user)
}

// AttachmentOfUser is AttachmentOf for a name without "client.".
func AttachmentOfUser(user string) (string, bool) {
	rest, ok := strings.CutPrefix(user, userPrefix)
	i := strings.LastIndexByte(rest, '.')
	if !ok || i <= 0 {
		return "", false
	}
	if n, err := strconv.ParseInt(rest[i+1:], 10, 64); err != nil || n < 1 {
		return "", false
	}
	return rest[:i], true
}

// ClientName is Ceph's name of a client instance: its address, ip:port/nonce
// ([ip]:port/nonce for IPv6), from any form Ceph or the kernel prints it in
// ([type:]ip:port/nonce). The provider records an attachment's clients by it, and
// a release statement names them so.
func ClientName(addr string) (string, error) {
	hp, nonce, ok := strings.Cut(BareAddr(addr), "/")
	if !ok {
		return "", fmt.Errorf("client address %q has no nonce", addr)
	}
	ap, err := netip.ParseAddrPort(hp)
	if err != nil {
		return "", fmt.Errorf("client address %q: %w", addr, err)
	}
	n, err := strconv.ParseUint(nonce, 10, 32)
	if err != nil {
		return "", fmt.Errorf("client address %q: nonce: %w", addr, err)
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()).String() + "/" + strconv.FormatUint(n, 10), nil
}

// BareAddr strips an address's messenger type: a lock owner's is
// "v1:ip:port/nonce", a watcher's "ip:port/nonce".
func BareAddr(addr string) string {
	for _, p := range []string{"v1:", "v2:", "any:"} {
		if a, ok := strings.CutPrefix(addr, p); ok {
			return a
		}
	}
	return addr
}

// Connection is a decoded ceph-rbd VolumeConnection.
//
// Its String, GoString and LogValue leave the key out, but fmt calls
// String and GoString only on values it can reach: a Connection in an
// unexported struct field (or within one) is printed field by field, its
// key with it. A type that holds one there prints itself.
type Connection struct {
	Pool, Namespace, Image string
	MonHost, FSID          string
	// User is the cephx user, without "client."; Key its key. Never log
	// Key. Address is what the clients of the credential state as their own: made up
	// for this credential alone, no real host has it. The three are the
	// connection's credential ("<user>:<key>:<address>"), which AuthorizeHost
	// answers: a published connection has none of them.
	User, Key string
	Address   netip.Addr
}

// String prints c without its key, as GoString (%#v) and LogValue do:
// nothing prints the key.
func (c Connection) String() string {
	key := "none"
	if c.Key != "" {
		key = "redacted"
	}
	return fmt.Sprintf("%s (mon_host %s, fsid %s, user %q, key %s, address %s)", c.Handle(), c.MonHost, c.FSID, c.User, key, c.Address)
}

// GoString is String.
func (c Connection) GoString() string { return "rbdconn.Connection{" + c.String() + "}" }

// LogValue is c without its key.
func (c Connection) LogValue() slog.Value {
	return slog.GroupValue(slog.String("handle", c.Handle()), slog.String("mon_host", c.MonHost), slog.String("fsid", c.FSID), slog.String("user", c.User), slog.Bool("key", c.Key != ""), slog.Any("address", c.Address))
}

// Handle is <pool>/<namespace>/<image>.
func (c Connection) Handle() string { return c.Pool + "/" + c.Namespace + "/" + c.Image }

// Credential is c's credential, "<user>:<key>:<address>"; nil without a user.
// Never log it.
func (c Connection) Credential() []byte {
	if c.User == "" {
		return nil
	}
	return fmt.Appendf(nil, "%s:%s:%s", c.User, c.Key, c.Address)
}

// Proto encodes c.
func (c Connection) Proto() *corev1alpha1.VolumeConnection {
	return &corev1alpha1.VolumeConnection{
		Driver:     Driver,
		Handle:     c.Handle(),
		Attributes: map[string]string{AttrMonHost: c.MonHost, AttrClusterFSID: c.FSID},
		Credential: c.Credential(),
	}
}

// Parse decodes a ceph-rbd connection. Its errors never contain the
// credential.
func Parse(vc *corev1alpha1.VolumeConnection) (Connection, error) {
	c, err := ParseWithoutKey(vc)
	if err != nil {
		return Connection{}, err
	}
	if len(vc.GetCredential()) == 0 {
		return Connection{}, errors.New("the connection has no credential")
	}
	if c.User == "" || c.Key == "" || !c.Address.IsValid() {
		return Connection{}, errors.New("the connection's credential is not <user>:<key>:<address>")
	}
	return c, nil
}

// ParseWithoutKey decodes a ceph-rbd connection as Parse does, but takes
// one without a credential, or whose credential has no key: a stored
// connection (WithoutKey) names its image and user all the same.
func ParseWithoutKey(vc *corev1alpha1.VolumeConnection) (Connection, error) {
	if vc == nil {
		return Connection{}, errors.New("no connection")
	}
	if vc.GetDriver() != Driver {
		return Connection{}, fmt.Errorf("connection driver %q, want %s", vc.GetDriver(), Driver)
	}
	parts := strings.Split(vc.GetHandle(), "/")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Connection{}, fmt.Errorf("handle %q is not <pool>/<namespace>/<image>", vc.GetHandle())
	}
	c := Connection{
		Pool: parts[0], Namespace: parts[1], Image: parts[2],
		MonHost: vc.GetAttributes()[AttrMonHost],
		FSID:    vc.GetAttributes()[AttrClusterFSID],
	}
	var rest, address string
	c.User, rest, _ = strings.Cut(string(vc.GetCredential()), ":")
	c.Key, address, _ = strings.Cut(rest, ":")
	// Left out if it is none: an error would show what may be a key.
	c.Address, _ = netip.ParseAddr(address)
	if c.MonHost == "" {
		return Connection{}, fmt.Errorf("the connection has no %s attribute", AttrMonHost)
	}
	// The values end up in a ceph.conf, a keyring and qemu options.
	for name, v := range map[string]string{"handle": vc.GetHandle(), AttrMonHost: c.MonHost, AttrClusterFSID: c.FSID, "credential": string(vc.GetCredential())} {
		if strings.ContainsAny(v, "\r\n") {
			return Connection{}, fmt.Errorf("the connection's %s contains a line break", name)
		}
	}
	return c, nil
}

// WithoutKey returns credential without its key: the user's name and the
// address, which may be stored and logged. It is nil for what is no credential of
// this driver.
func WithoutKey(credential []byte) []byte {
	user, rest, _ := strings.Cut(string(credential), ":")
	_, address, ok := strings.Cut(rest, ":")
	ip, err := netip.ParseAddr(address)
	if !ok || err != nil {
		return nil
	}
	return fmt.Appendf(nil, "%s::%s", user, ip)
}

// Scope is where caps are good: for clients that state Client as their address,
// which connect from one of Networks (single addresses, as a /32 or /128). A zero
// Scope is no limit.
type Scope struct {
	Client   netip.Addr
	Networks []string
}

// mon scopes a grant of the monitors, which look at the address that a client
// states. They compare it only if it is of the family of the connection.
func (s Scope) mon(grant string) string {
	if !s.Client.IsValid() {
		return grant
	}
	return grant + " network " + netip.PrefixFrom(s.Client, s.Client.BitLen()).String()
}

// osd scopes grants of the OSDs, each once per network: they look at the address
// that a client connects from.
func (s Scope) osd(grants ...string) string {
	if len(s.Networks) == 0 {
		return strings.Join(grants, ", ")
	}
	var out []string
	for _, n := range s.Networks {
		for _, g := range grants {
			out = append(out, g+" network "+n)
		}
	}
	return strings.Join(out, ", ")
}

// Caps returns the cephx caps of an attachment of image, whose RBD image id
// is imageID, in namespace ns of pool, as the mon and osd cap strings.
//
// The OSD caps cover the objects librbd needs to open, read, write and
// watch that one image, and nothing else of the namespace: the pool-level
// rbd metadata (only its metadata_list method), the namespace's RBD
// directory (librbd asserts the namespace exists) and the image's id
// object, read-only; its header, data and object-map objects, read-write
// (watch, exclusive lock and object map updates are class calls on them).
// Read-only is "r class-read" and not "rx": x covers the classes' methods that
// write too, which break the lock, resize the image, or make a data object.
// So the key cannot create images, nor raw objects of other names, nor reach
// anything the provider keeps elsewhere.
//
// The mon caps are 'allow r': no 'profile rbd', whose 'osd blocklist'
// command would let a key blocklist any address. The attachment's librbd
// therefore must not blocklist a lock owner it breaks
// (rbd_blocklist_on_break_lock = false): the provider's Fence does.
//
// A read-only attachment gets the same objects read-only.
//
// The caps hold only within where. The OSDs check, for each operation, the address
// that a client connects from, so a ticket is worth nothing from another host. The
// monitors check the address that a client states, and give one that states another
// no map of the cluster: it cannot even find the OSDs. So whoever leaves out the
// address of the credential, or states another one, maps nothing, and a block of that
// address reaches every client of the credential. That is against mistakes, not
// against root on the host, which can state what it likes. Only an import's user,
// on the provider's own host, has no such limit.
func Caps(pool, ns, image, imageID string, where Scope, readOnly bool) (mon, osd string) {
	const read = "r class-read"
	rw := "rwx"
	if readOnly {
		rw = read
	}
	at := fmt.Sprintf("pool=%s namespace=%s object_prefix", pool, ns)
	grants := []string{
		fmt.Sprintf(`allow pool=%s namespace="" object_prefix rbd_info class rbd metadata_list`, pool),
		fmt.Sprintf("allow %s %s rbd_directory", read, at),
		fmt.Sprintf("allow %s %s rbd_id.%s", read, at, image),
		fmt.Sprintf("allow %s %s rbd_header.%s", rw, at, imageID),
		fmt.Sprintf("allow %s %s rbd_data.%s.", rw, at, imageID),
		fmt.Sprintf("allow %s %s rbd_object_map.%s", rw, at, imageID),
	}
	return where.mon("allow r"), where.osd(grants...)
}

// ExcludedCaps returns the cephx caps of an attachment that a Fence cut off. Its
// user stays for one thing: the host's kernel client may have to log in again, and
// must still be told that it is blocklisted (krbdplugin, kernel.Probe). An OSD
// looks at the caps first, and at its blocklist then, so the one operation that
// the plugin asks with, the size of the image, stays allowed. No data can be read
// with them, and nothing written, locked or watched.
func ExcludedCaps(pool, ns, imageID string, where Scope) (mon, osd string) {
	return where.mon("allow r"),
		where.osd(fmt.Sprintf("allow pool=%s namespace=%s object_prefix rbd_header.%s class rbd get_size", pool, ns, imageID))
}

// CapsExcluded reports whether osd caps are ExcludedCaps, and not Caps.
func CapsExcluded(osd string) bool {
	return strings.Contains(osd, "class rbd get_size") && !strings.Contains(osd, " rbd_data.")
}

// CapsOn reports whether osd caps given by Caps or ExcludedCaps are on namespace
// ns of pool.
func CapsOn(osd, pool, ns string) bool {
	return strings.Contains(osd, fmt.Sprintf(" pool=%s namespace=%s object_prefix ", pool, ns))
}

// The cephx key types (Ceph's CEPH_CRYPTO_*), the first field of a key.
// Ceph 20's monitors create aes256k keys unless told otherwise
// (auth_preferred_cipher, or get-or-create's key_type).
const (
	// KeyTypeAES ("aes"): AES-128-CBC, a 16-byte secret.
	KeyTypeAES = 1
	// KeyTypeAES256K ("aes256k", AES256KRB5): AES256-CTS-HMAC384-192, a
	// 32-byte secret. The kernel client has it from Linux 7.0 (and 6.18.66).
	KeyTypeAES256K = 2
)

// KeyType returns the type and secret length of a cephx key, its base64
// decoded: a little-endian u16 type, the 8-byte creation time, a u16
// length, the secret. ok is false for anything shorter than its length
// says.
func KeyType(raw []byte) (typ, secretLen int, ok bool) {
	if len(raw) < 12 {
		return 0, 0, false
	}
	typ, secretLen = int(binary.LittleEndian.Uint16(raw)), int(binary.LittleEndian.Uint16(raw[10:]))
	return typ, secretLen, len(raw) >= 12+secretLen
}

// KeyTypeName is Ceph's name of key type typ, as get-or-create's key_type
// takes it: "aes", "aes256k", or the number.
func KeyTypeName(typ int) string {
	switch typ {
	case KeyTypeAES:
		return "aes"
	case KeyTypeAES256K:
		return "aes256k"
	}
	return strconv.Itoa(typ)
}
