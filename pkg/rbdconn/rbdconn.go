// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package rbdconn is the ceph-rbd VolumeConnection rbdruntime publishes and
// krbdplugin stages (spec §3, §11): driver "ceph-rbd", handle
// <pool>/<namespace>/<image>, attributes mon_host and cluster_fsid, and the
// attachment's cephx key as the credential. The cephx user is not in the
// connection: it is derived from the attachment id (User).
package rbdconn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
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

// User is attachment id's cephx user, without "client.".
func User(attachmentID string) string { return userPrefix + attachmentID }

// AttachmentOf returns the attachment id of a cephx entity name
// ("client.ecto-<id>"), and false for any other entity.
func AttachmentOf(entity string) (string, bool) {
	id, ok := strings.CutPrefix(entity, "client."+userPrefix)
	return id, ok && id != ""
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
	// Key is the attachment's cephx key. Never log it.
	Key string
}

// String prints c without its key, as GoString (%#v) and LogValue do:
// nothing prints the key.
func (c Connection) String() string {
	key := "none"
	if c.Key != "" {
		key = "redacted"
	}
	return fmt.Sprintf("%s (mon_host %s, fsid %s, key %s)", c.Handle(), c.MonHost, c.FSID, key)
}

// GoString is String.
func (c Connection) GoString() string { return "rbdconn.Connection{" + c.String() + "}" }

// LogValue is c without its key.
func (c Connection) LogValue() slog.Value {
	return slog.GroupValue(slog.String("handle", c.Handle()), slog.String("mon_host", c.MonHost), slog.String("fsid", c.FSID), slog.Bool("key", c.Key != ""))
}

// Handle is <pool>/<namespace>/<image>.
func (c Connection) Handle() string { return c.Pool + "/" + c.Namespace + "/" + c.Image }

// Proto encodes c.
func (c Connection) Proto() *corev1alpha1.VolumeConnection {
	return &corev1alpha1.VolumeConnection{
		Driver:     Driver,
		Handle:     c.Handle(),
		Attributes: map[string]string{AttrMonHost: c.MonHost, AttrClusterFSID: c.FSID},
		Credential: []byte(c.Key),
	}
}

// Parse decodes a ceph-rbd connection. Its errors never contain the
// credential.
func Parse(vc *corev1alpha1.VolumeConnection) (Connection, error) {
	c, err := ParseWithoutKey(vc)
	if err != nil {
		return Connection{}, err
	}
	if c.Key == "" {
		return Connection{}, errors.New("the connection has no credential")
	}
	return c, nil
}

// ParseWithoutKey decodes a ceph-rbd connection as Parse does, but takes
// one without a credential: a stored connection, its key removed, names
// its image all the same.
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
		Key:     string(vc.GetCredential()),
	}
	if c.MonHost == "" {
		return Connection{}, fmt.Errorf("the connection has no %s attribute", AttrMonHost)
	}
	// The values end up in a ceph.conf, a keyring and qemu options.
	for name, v := range map[string]string{"handle": vc.GetHandle(), AttrMonHost: c.MonHost, AttrClusterFSID: c.FSID, "credential": c.Key} {
		if strings.ContainsAny(v, "\r\n") {
			return Connection{}, fmt.Errorf("the connection's %s contains a line break", name)
		}
	}
	return c, nil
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
// So the key cannot create images, nor raw objects of other names, nor reach
// anything the provider keeps elsewhere.
//
// The mon caps are 'allow r': no 'profile rbd', whose 'osd blocklist'
// command would let a key blocklist any address. The attachment's librbd
// therefore must not blocklist a lock owner it breaks
// (rbd_blocklist_on_break_lock = false): the provider's Fence does.
//
// A read-only attachment gets the same objects read-only.
func Caps(pool, ns, image, imageID string, readOnly bool) (mon, osd string) {
	rw := "rwx"
	if readOnly {
		rw = "rx"
	}
	at := fmt.Sprintf("pool=%s namespace=%s object_prefix", pool, ns)
	grants := []string{
		fmt.Sprintf(`allow pool=%s namespace="" object_prefix rbd_info class rbd metadata_list`, pool),
		fmt.Sprintf("allow rx %s rbd_directory", at),
		fmt.Sprintf("allow rx %s rbd_id.%s", at, image),
		fmt.Sprintf("allow %s %s rbd_header.%s", rw, at, imageID),
		fmt.Sprintf("allow %s %s rbd_data.%s.", rw, at, imageID),
		fmt.Sprintf("allow %s %s rbd_object_map.%s", rw, at, imageID),
	}
	return "allow r", strings.Join(grants, ", ")
}

// CapsOn reports whether osd caps given by Caps are on namespace ns of pool.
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
