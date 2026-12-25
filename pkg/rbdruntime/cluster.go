// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase-provider-ceph/internal/faults"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

const (
	// ImageName is every volume's image, in the volume's namespace.
	ImageName = "disk"
	// imageFeatures are the features of every volume's image (spec §3,
	// §11): all of them krbd maps (0x3d); never journaling, which it
	// cannot.
	imageFeatures = rbd.FeatureLayering | rbd.FeatureExclusiveLock | rbd.FeatureObjectMap | rbd.FeatureFastDiff | rbd.FeatureDeepFlatten
)

func (c *cluster) namespaceExists(ns string) (bool, error) {
	ioctx, err := c.ioctx("")
	if err != nil {
		return false, err
	}
	defer ioctx.Destroy()
	return rbd.NamespaceExists(ioctx.IOContext, ns)
}

// namespaces lists the pool's RBD namespaces: one per volume created.
func (c *cluster) namespaces() ([]string, error) {
	ioctx, err := c.ioctx("")
	if err != nil {
		return nil, err
	}
	defer ioctx.Destroy()
	names, err := rbd.NamespaceList(ioctx.IOContext)
	if err != nil {
		return nil, fmt.Errorf("listing the namespaces: %w", err)
	}
	return names, nil
}

// ensureNamespace creates RBD namespace ns unless it exists.
func (c *cluster) ensureNamespace(ns string) error {
	ioctx, err := c.ioctx("")
	if err != nil {
		return err
	}
	defer ioctx.Destroy()
	if ok, err := rbd.NamespaceExists(ioctx.IOContext, ns); err != nil || ok {
		return err
	}
	if err := rbd.NamespaceCreate(ioctx.IOContext, ns); err != nil && !errors.Is(err, rbd.ErrExist) {
		return fmt.Errorf("creating namespace %s: %w", ns, err)
	}
	return nil
}

// removeNamespace removes RBD namespace ns; a missing one is fine.
func (c *cluster) removeNamespace(ns string) error {
	ioctx, err := c.ioctx("")
	if err != nil {
		return err
	}
	defer ioctx.Destroy()
	if err := rbd.NamespaceRemove(ioctx.IOContext, ns); err != nil && !errors.Is(err, rbd.ErrNotFound) {
		return fmt.Errorf("removing namespace %s: %w", ns, err)
	}
	return nil
}

// createImage creates the volume image of size bytes in ioctx's namespace,
// replacing one that exists: a new image reads as zeros.
func createImage(ioctx *rados.IOContext, size int64) error {
	if err := removeImage(ioctx); err != nil {
		return err
	}
	opts := rbd.NewRbdImageOptions()
	defer opts.Destroy()
	if err := opts.SetUint64(rbd.ImageOptionFeatures, imageFeatures); err != nil {
		return err
	}
	if err := rbd.CreateImage(ioctx, ImageName, uint64(size), opts); err != nil {
		return fmt.Errorf("creating the image: %w", err)
	}
	return nil
}

// resizeImage grows the volume image in ioctx's namespace to size bytes.
// An image a holder grew past size (its header is the holder's to write)
// is set to size in its header (setSize), never shrunk by librbd, which
// would visit every object between the sizes; it returns the image's size
// before, for the caller to log.
func resizeImage(ioctx *rados.IOContext, size int64) (int64, error) {
	img, err := rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		return 0, fmt.Errorf("opening the image: %w", err)
	}
	defer func() { _ = img.Close() }()
	cur, err := img.GetSize()
	if err != nil {
		return 0, fmt.Errorf("reading the image's size: %w", err)
	}
	if int64(cur) > size {
		id, err := img.GetId()
		if err != nil {
			return 0, fmt.Errorf("reading the image's id: %w", err)
		}
		return int64(cur), setSize(ioctx, id, size)
	}
	if err := img.Resize(uint64(size)); err != nil {
		return 0, fmt.Errorf("resizing the image: %w", err)
	}
	return int64(cur), nil
}

// removeImage removes the volume image in ioctx's namespace; a missing one
// is fine.
func removeImage(ioctx *rados.IOContext) error {
	if err := rbd.RemoveImage(ioctx, ImageName); err != nil && !errors.Is(err, rbd.ErrNotFound) {
		return fmt.Errorf("removing the image: %w", err)
	}
	return nil
}

// watchers returns the watchers of the volume image in ioctx's namespace,
// other than the provider itself; none without an image. A read-only open
// registers no watch of its own (Decision 7).
func (c *cluster) watchers(ioctx *rados.IOContext) ([]rbd.ImageWatcher, error) {
	self := c.self()
	img, err := rbd.OpenImageReadOnly(ioctx, ImageName, rbd.NoSnapshot)
	if errors.Is(err, rbd.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("opening the image: %w", err)
	}
	defer func() { _ = img.Close() }()
	all, err := img.ListWatchers()
	if err != nil {
		return nil, fmt.Errorf("listing the image's watchers: %w", err)
	}
	var out []rbd.ImageWatcher
	for _, w := range all {
		if uint64(w.Id) != self {
			out = append(out, w)
		}
	}
	return out, nil
}

// errno returns the positive Ceph errno err carries, or 0.
func errno(err error) int {
	var ce interface{ ErrorCode() int }
	if !errors.As(err, &ce) {
		return 0
	}
	if c := ce.ErrorCode(); c < 0 {
		return -c
	} else {
		return c
	}
}

// errCapsConflict: an attachment's user exists with other caps, i.e. for
// another volume or another read_only.
var errCapsConflict = errors.New("the user exists with other caps")

// errKeyTypeRefused: the monitors refuse to create a key of the type asked
// for (Config.AttachmentKeyType): one they do not allow for auth
// (auth_allowed_ciphers), or an insecure one (aes) while they allow
// creating none (mon_auth_allow_insecure_key, which their next health
// check turns on once aes is allowed).
var errKeyTypeRefused = errors.New("the monitors refuse the key type")

// keyTypeHint says what makes the monitors create keys of keyType
// (Config.AttachmentKeyType).
func keyTypeHint(keyType string) string {
	switch keyType {
	case "aes":
		return "allow aes on the monitors besides aes256k: ceph mon set auth_allowed_ciphers aes256k,aes"
	case "aes256k":
		return "the monitors must allow aes256k (auth_allowed_ciphers), and all of them support it (Ceph 20)"
	}
	return "the monitors' auth_preferred_cipher must be one of their auth_allowed_ciphers"
}

// keyTypeRefusals are in what the monitors answer, with EINVAL, to a
// get-or-create whose key_type they refuse (AuthMonitor::get_cipher_type).
var keyTypeRefusals = []string{"key type", "key with type", "AES256KRB5"}

// getOrCreateError classifies the error of a get-or-create of entity with a
// key of keyType. EINVAL is a key type the monitors refuse when their
// answer says so (keyTypeRefusals), or, keyType set, when the entity does
// not exist (exists): only an existing user's caps can conflict. Any other
// EINVAL is errCapsConflict; other errors are returned as they are.
func getOrCreateError(entity, keyType string, err error, exists func() (bool, error)) error {
	if errno(err) != int(syscall.EINVAL) {
		return err
	}
	refused := slices.ContainsFunc(keyTypeRefusals, func(s string) bool { return strings.Contains(err.Error(), s) })
	if !refused && keyType != "" {
		ok, xerr := exists()
		if xerr != nil {
			return fmt.Errorf("%s: %w; looking the user up: %w", entity, err, xerr)
		}
		refused = !ok
	}
	if !refused {
		return fmt.Errorf("%s: %w", entity, errCapsConflict)
	}
	name := keyType
	if name == "" {
		name = "(the monitors' auth_preferred_cipher)"
	}
	return fmt.Errorf("%s: %w %s: %w", entity, errKeyTypeRefused, name, err)
}

// entityExists reports whether cephx entity exists.
func (c *cluster) entityExists(entity string) (bool, error) {
	_, err := c.mon(map[string]any{"prefix": "auth get", "entity": entity, "format": "json"})
	if errno(err) == int(syscall.ENOENT) {
		return false, nil
	}
	return err == nil, err
}

// mon runs a monitor command given as a JSON object.
func (c *cluster) mon(cmd map[string]any) ([]byte, error) {
	b, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	var out []byte
	var info string
	err = c.withConn(func(conn *rados.Conn) error {
		out, info, err = conn.MonCommand(b)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("mon command %v: %w (%s)", cmd["prefix"], err, strings.TrimSpace(info))
	}
	return out, nil
}

// ensureEntity creates cephx user entity with caps on the image imageID in
// namespace ns (rbdconn.Caps), within where, with a key of keyType (empty:
// the monitors' preferred type), or returns the key of the one that exists
// with the same caps (errCapsConflict with others). Its errors never
// contain the key.
func (c *cluster) ensureEntity(entity, ns, imageID string, where rbdconn.Scope, readOnly bool, keyType string) (string, error) {
	mon, osd := rbdconn.Caps(c.pool, ns, ImageName, imageID, where, readOnly)
	cmd := map[string]any{
		"prefix": "auth get-or-create",
		"entity": entity,
		"caps":   []string{"mon", mon, "osd", osd},
		"format": "json",
	}
	if keyType != "" {
		cmd["key_type"] = keyType
	}
	out, err := c.mon(cmd)
	if err != nil {
		return "", getOrCreateError(entity, keyType, err, func() (bool, error) { return c.entityExists(entity) })
	}
	var users []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 || users[0].Key == "" {
		return "", fmt.Errorf("auth get-or-create %s: an answer without exactly one key", entity)
	}
	return users[0].Key, nil
}

// revokeImport revokes an import's user (revokeEntity), its sessions
// blocklisted for blocklistExpiry: the import's qemu-img is librbd, which
// stays cut off once it learned it is blocklisted, and the provider kills
// it.
func (c *cluster) revokeImport(user, ns string) ([]string, error) {
	return c.revokeEntity("client."+user, ns, c.deleteUser, func(addrs []string) error {
		exp, err := c.blocklistExpiry()
		if err != nil {
			return err
		}
		return errors.Join(inParallel(len(addrs), func(i int) error { return c.blocklist(addrs[i], exp.Expire) })...)
	})
}

// deleteUser deletes cephx user entity, and blocklists nobody.
func (c *cluster) deleteUser(entity string) error {
	_, err := c.mon(map[string]any{"prefix": "auth rm", "entity": entity})
	return err
}

// exclude leaves cephx user entity rbdconn.ExcludedCaps; one that is gone stays so.
func (c *cluster) exclude(entity, ns, imageID string, where rbdconn.Scope) error {
	mon, osd := rbdconn.ExcludedCaps(c.pool, ns, imageID, where)
	_, err := c.mon(map[string]any{"prefix": "auth caps", "entity": entity, "caps": []string{"mon", mon, "osd", osd}})
	if errno(err) == int(syscall.ENOENT) {
		return nil
	}
	return err
}

// setCaps sets cephx user entity's caps to an attachment's of the image
// imageID in namespace ns, within where, read-only or read-write
// (rbdconn.Caps). The user must exist: auth caps never creates one.
func (c *cluster) setCaps(entity, ns, imageID string, where rbdconn.Scope, readOnly bool) error {
	ok, err := c.entityExists(entity)
	if err != nil {
		return err
	}
	if !ok {
		return status.Errorf(codes.FailedPrecondition, "the attachment's user %s is gone (unpublished or fenced)", entity)
	}
	mon, osd := rbdconn.Caps(c.pool, ns, ImageName, imageID, where, readOnly)
	_, err = c.mon(map[string]any{"prefix": "auth caps", "entity": entity, "caps": []string{"mon", mon, "osd", osd}})
	return err
}

// mergeAddrs adds the canonical forms of addrs to have, sorted, once each.
func mergeAddrs(have, addrs []string) []string {
	set := map[string]bool{}
	for _, a := range have {
		set[a] = true
	}
	for _, a := range addrs {
		if c, err := canonAddr(a); err == nil {
			set[c] = true
		}
	}
	return slices.Sorted(maps.Keys(set))
}

// revokeEntity blocks the clients of cephx user entity (block), ends its rights with
// end, and blocks the clients that came up meanwhile. It returns their addresses. A
// user of the same name with caps outside ns is another's, and left alone.
func (c *cluster) revokeEntity(entity, ns string, end func(entity string) error, block func(addrs []string) error) ([]string, error) {
	exists, on, err := c.userOn(entity, ns)
	if err != nil {
		return nil, err
	}
	if exists && !on {
		return nil, nil
	}
	done := map[string]bool{}
	blocklistSessions := func() error {
		ss, err := c.sessions()
		if err != nil {
			return err
		}
		var addrs []string
		for _, s := range ss {
			if s.Entity != entity {
				continue
			}
			for _, a := range s.Addrs {
				if !done[a] {
					done[a] = true
					addrs = append(addrs, a)
				}
			}
		}
		if len(addrs) == 0 {
			return nil
		}
		// All at once: the monitors commit them together. A failure fails
		// the call, so done counts only when all are blocklisted.
		return block(addrs)
	}
	if err := blocklistSessions(); err != nil {
		return nil, err
	}
	if exists {
		if err := end(entity); err != nil {
			return nil, err
		}
		if err := faults.Hit("rbdruntime.revoke.ended"); err != nil {
			return nil, err
		}
		if err := blocklistSessions(); err != nil {
			return nil, err
		}
	}
	if err := c.blocklisted(len(done)); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(done)), nil
}

// cephxUser is a cephx user's caps, by service, and key. Never log it.
type cephxUser struct {
	caps map[string]string
	key  string
}

// user returns cephx user entity, nil when there is none. Its errors never
// contain the key.
func (c *cluster) user(entity string) (*cephxUser, error) {
	out, err := c.mon(map[string]any{"prefix": "auth get", "entity": entity, "format": "json"})
	if errno(err) == int(syscall.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// The answer holds the key: it is decoded, never logged or returned.
	var users []struct {
		Key  string            `json:"key"`
		Caps map[string]string `json:"caps"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 {
		return nil, fmt.Errorf("auth get %s: an answer without exactly one user", entity)
	}
	return &cephxUser{caps: users[0].Caps, key: users[0].Key}, nil
}

// usersOn returns the attachments' cephx users whose caps are on namespace ns.
func (c *cluster) usersOn(ns string) ([]string, error) {
	out, err := c.mon(map[string]any{"prefix": "auth ls", "format": "json"})
	if err != nil {
		return nil, err
	}
	// The answer holds every key: only names and caps are decoded.
	var all struct {
		Dump *[]struct {
			Entity string            `json:"entity"`
			Caps   map[string]string `json:"caps"`
		} `json:"auth_dump"`
	}
	if err := json.Unmarshal(out, &all); err != nil || all.Dump == nil {
		return nil, errors.New("auth ls: an answer without a list of users")
	}
	var users []string
	for _, u := range *all.Dump {
		if _, ok := rbdconn.AttachmentOf(u.Entity); ok && rbdconn.CapsOn(u.Caps["osd"], c.pool, ns) {
			users = append(users, u.Entity)
		}
	}
	return users, nil
}

// userOn reports whether cephx user entity exists, and whether its caps
// are on namespace ns.
func (c *cluster) userOn(entity, ns string) (exists, on bool, err error) {
	u, err := c.user(entity)
	if err != nil || u == nil {
		return false, false, err
	}
	return true, rbdconn.CapsOn(u.caps["osd"], c.pool, ns), nil
}

// monSession is a client's session with a monitor.
type monSession struct {
	// Entity is the client's entity name, e.g. client.ecto-att1.
	Entity string
	// GID is its global id: a watcher or a lock owner names a client by
	// it (client.<gid>), not by its entity name.
	GID int64
	// Addrs are its addresses, ip:port/nonce, as the OSD blocklist takes
	// them.
	Addrs []string
}

// sessions returns the client sessions of the monitors in quorum (spec §3
// Fence, §10). A monitor out of quorum (down, or cut off) serves no
// client: its clients hunt for one in quorum, and their sessions move
// there. So a monitor down fails no revocation. A monitor in quorum that
// does not answer (it went down, and the others have not noticed yet: an
// election takes them seconds) is asked again, the quorum read anew each
// time, until it answers or leaves the quorum, for at most quorumSettle;
// then the call fails: a monitor the provider cannot reach may still serve
// clients.
//
// A partial answer is safe because revocation is additive and repeated:
// revokeEntity reads the sessions before and after it ends the user's access,
// and Fence blocklists a watcher or lock owner without a session in either
// answer (fence). A client between monitors at both reads, without a
// watch or lock, is missed, as is any client without a session (§10).
func (c *cluster) sessions() ([]monSession, error) {
	quorum, err := c.quorum()
	if err != nil {
		return nil, err
	}
	var all []monSession
	failed := map[string]error{}
	for _, m := range quorum {
		ss, err := c.monSessions(m)
		if err != nil {
			failed[m] = err
			continue
		}
		all = append(all, ss...)
	}
	if len(failed) == 0 {
		return all, nil
	}
	deadline := time.Now().Add(quorumSettle)
	for len(failed) > 0 {
		if quorum, err = c.quorum(); err != nil {
			return nil, err
		}
		for _, m := range slices.Sorted(maps.Keys(failed)) {
			if !slices.Contains(quorum, m) {
				c.log.Warn("a monitor left the quorum while its sessions were read; its clients move to the others", "mon", m, "error", failed[m])
				delete(failed, m)
				continue
			}
			ss, err := c.monSessions(m)
			if err != nil {
				if time.Now().After(deadline) {
					return nil, err
				}
				failed[m] = err
				continue
			}
			delete(failed, m)
			all = append(all, ss...)
		}
		if len(failed) > 0 {
			time.Sleep(time.Second)
		}
	}
	return all, nil
}

// quorumSettle bounds how long sessions waits for a monitor in quorum that
// does not answer to answer or leave the quorum.
const quorumSettle = time.Minute

// quorum returns the names of the monitors in quorum.
func (c *cluster) quorum() ([]string, error) {
	st, err := c.quorumStatus()
	if err != nil {
		return nil, err
	}
	return st.Names, nil
}

// quorumStatus has the monitors in quorum, and all of them.
type quorumStatus struct {
	Names  []string        `json:"quorum_names"`
	Monmap json.RawMessage `json:"monmap"`
}

func (c *cluster) quorumStatus() (*quorumStatus, error) {
	out, err := c.mon(map[string]any{"prefix": "quorum_status", "format": "json"})
	if err != nil {
		return nil, err
	}
	st := &quorumStatus{}
	if err := json.Unmarshal(out, st); err != nil {
		return nil, fmt.Errorf("decoding quorum_status: %w", err)
	}
	if len(st.Names) == 0 {
		return nil, errors.New("quorum_status names no monitor in quorum")
	}
	return st, nil
}

// monSessions returns the client sessions of monitor name.
func (c *cluster) monSessions(name string) ([]monSession, error) {
	cmd, err := json.Marshal(map[string]any{"prefix": "sessions", "format": "json"})
	if err != nil {
		return nil, err
	}
	var out []byte
	var info string
	err = c.withConn(func(conn *rados.Conn) error {
		var err error
		out, info, err = conn.MonCommandTarget(name, [][]byte{cmd})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("sessions of mon.%s: %w (%s)", name, err, strings.TrimSpace(info))
	}
	var sessions []struct {
		EntityName string `json:"entity_name"`
		GlobalID   int64  `json:"global_id"`
		Addrs      struct {
			Vec []struct {
				Addr  string `json:"addr"`
				Nonce uint64 `json:"nonce"`
			} `json:"addrvec"`
		} `json:"addrs"`
	}
	if err := json.Unmarshal(out, &sessions); err != nil {
		return nil, fmt.Errorf("decoding the sessions of mon.%s: %w", name, err)
	}
	var all []monSession
	for _, s := range sessions {
		if s.GlobalID == 0 || s.EntityName == "" {
			continue
		}
		ms := monSession{Entity: s.EntityName, GID: s.GlobalID}
		for _, a := range s.Addrs.Vec {
			ms.Addrs = append(ms.Addrs, fmt.Sprintf("%s/%d", a.Addr, a.Nonce))
		}
		all = append(all, ms)
	}
	if c.monSessionsHook != nil {
		all = c.monSessionsHook(name, all)
	}
	return all, nil
}

// blocklist adds a client address (ip:port/nonce; ip:0/0 is every client
// of that ip) to the OSD blocklist for expire. The monitor takes the
// expiry only as a JSON number with a fraction.
func (c *cluster) blocklist(addr string, expire time.Duration) error {
	_, err := c.mon(map[string]any{
		"prefix": "osd blocklist", "blocklistop": "add", "addr": addr,
		"expire": json.Number(strconv.FormatFloat(expire.Seconds(), 'f', 1, 64)),
	})
	return err
}

// blocklisted waits, after n addresses were blocklisted, for the OSD map
// that lists them, as librbd does when it breaks a lock: the next holder's
// operations carry that map's epoch, so no OSD serves them before it
// refuses the blocklisted clients.
func (c *cluster) blocklisted(n int) error {
	if n == 0 {
		return nil
	}
	return c.withConn(func(conn *rados.Conn) error { return conn.WaitForLatestOSDMap() })
}

// imageID returns the RBD image id of the volume image in ioctx's
// namespace: an attachment's caps name its objects by it.
func imageID(ioctx *rados.IOContext) (string, error) {
	img, err := rbd.OpenImageReadOnly(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		return "", fmt.Errorf("opening the image: %w", err)
	}
	defer func() { _ = img.Close() }()
	id, err := img.GetId()
	if err != nil {
		return "", fmt.Errorf("reading the image's id: %w", err)
	}
	return id, nil
}
