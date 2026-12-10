// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

const (
	// ImageName is every volume's image, in the volume's namespace.
	ImageName = "disk"
	// imageFeatures are the features of every volume's image (spec §3).
	imageFeatures = rbd.FeatureLayering | rbd.FeatureExclusiveLock | rbd.FeatureObjectMap | rbd.FeatureFastDiff
)

// cluster is the provider's connection to Ceph.
type cluster struct {
	conn    *rados.Conn
	pool    string
	user    string
	monHost string
	fsid    string
	// addr is the connection's own address (ip:port/nonce).
	addr string
	// self is the connection's global id: the provider's own watch on an
	// image is never a holder's.
	self uint64
}

func dialCluster(cfg Config) (*cluster, error) {
	conn, err := rados.NewConnWithUser(cfg.User)
	if err != nil {
		return nil, err
	}
	err = conn.ReadConfigFile(cfg.ConfPath)
	for _, o := range [][2]string{{"keyring", cfg.KeyringPath}, {"rados_mon_op_timeout", "30"}, {"rados_osd_op_timeout", "30"}} {
		if err == nil {
			err = conn.SetConfigOption(o[0], o[1])
		}
	}
	if err == nil {
		err = conn.Connect()
	}
	if err != nil {
		conn.Shutdown()
		return nil, fmt.Errorf("connecting to Ceph as client.%s: %w", cfg.User, err)
	}
	c := &cluster{conn: conn, pool: cfg.Pool, user: cfg.User, self: conn.GetInstanceID()}
	if c.addr, err = conn.GetAddrs(); err == nil {
		c.fsid, err = conn.GetFSID()
	}
	if err == nil {
		c.monHost, err = conn.GetConfigOption("mon_host")
	}
	if err == nil {
		var ioctx *rados.IOContext
		if ioctx, err = conn.OpenIOContext(cfg.Pool); err == nil {
			ioctx.Destroy()
		} else {
			err = fmt.Errorf("pool %s: %w", cfg.Pool, err)
		}
	}
	if err != nil {
		conn.Shutdown()
		return nil, err
	}
	return c, nil
}

func (c *cluster) close() { c.conn.Shutdown() }

// ioctx returns an I/O context on the pool in namespace ns ("" is the
// default namespace). Destroy it.
func (c *cluster) ioctx(ns string) (*rados.IOContext, error) {
	ioctx, err := c.conn.OpenIOContext(c.pool)
	if err != nil {
		return nil, err
	}
	ioctx.SetNamespace(ns)
	return ioctx, nil
}

func (c *cluster) namespaceExists(ns string) (bool, error) {
	ioctx, err := c.ioctx("")
	if err != nil {
		return false, err
	}
	defer ioctx.Destroy()
	return rbd.NamespaceExists(ioctx, ns)
}

// ensureNamespace creates RBD namespace ns unless it exists.
func (c *cluster) ensureNamespace(ns string) error {
	ioctx, err := c.ioctx("")
	if err != nil {
		return err
	}
	defer ioctx.Destroy()
	if ok, err := rbd.NamespaceExists(ioctx, ns); err != nil || ok {
		return err
	}
	if err := rbd.NamespaceCreate(ioctx, ns); err != nil && !errors.Is(err, rbd.ErrExist) {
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
	if err := rbd.NamespaceRemove(ioctx, ns); err != nil && !errors.Is(err, rbd.ErrNotFound) {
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
func resizeImage(ioctx *rados.IOContext, size int64) error {
	img, err := rbd.OpenImage(ioctx, ImageName, rbd.NoSnapshot)
	if err != nil {
		return fmt.Errorf("opening the image: %w", err)
	}
	defer func() { _ = img.Close() }()
	if err := img.Resize(uint64(size)); err != nil {
		return fmt.Errorf("resizing the image: %w", err)
	}
	return nil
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
		if uint64(w.Id) != c.self {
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

// mon runs a monitor command given as a JSON object.
func (c *cluster) mon(cmd map[string]any) ([]byte, error) {
	b, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	out, info, err := c.conn.MonCommand(b)
	if err != nil {
		return nil, fmt.Errorf("mon command %v: %w (%s)", cmd["prefix"], err, strings.TrimSpace(info))
	}
	return out, nil
}

// ensureUser creates attachment id's cephx user with caps on the image
// imageID in namespace ns (rbdconn.Caps), or returns the key of the one that
// exists with the same caps (spec §3). Its errors never contain the key.
func (c *cluster) ensureUser(attachmentID, ns, imageID string, readOnly bool) (string, error) {
	mon, osd := rbdconn.Caps(c.pool, ns, ImageName, imageID, readOnly)
	entity := "client." + rbdconn.User(attachmentID)
	out, err := c.mon(map[string]any{
		"prefix": "auth get-or-create",
		"entity": entity,
		"caps":   []string{"mon", mon, "osd", osd},
		"format": "json",
	})
	if errno(err) == int(syscall.EINVAL) {
		return "", fmt.Errorf("%s: %w", entity, errCapsConflict)
	}
	if err != nil {
		return "", err
	}
	var users []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 || users[0].Key == "" {
		return "", fmt.Errorf("auth get-or-create %s: an answer without exactly one key", entity)
	}
	return users[0].Key, nil
}

// revokeUser revokes attachment id's cephx user, if its caps are on
// namespace ns (an attachment id released here may since have been
// published on another volume, whose user this volume must leave alone): it
// blocklists every monitor session of the user, deletes the user, and
// blocklists any session opened in between. Deleting the user alone ends
// no session: a client keeps its connections, and the service tickets it
// holds, which carry its caps. It returns the addresses it blocklisted. A
// missing user is fine.
func (c *cluster) revokeUser(attachmentID, ns string, expire time.Duration) ([]string, error) {
	entity := "client." + rbdconn.User(attachmentID)
	out, err := c.mon(map[string]any{"prefix": "auth get", "entity": entity, "format": "json"})
	if errno(err) == int(syscall.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// The answer holds the key: it is decoded, never logged or returned.
	var users []struct {
		Caps map[string]string `json:"caps"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 {
		return nil, fmt.Errorf("auth get %s: an answer without exactly one user", entity)
	}
	if !rbdconn.CapsOn(users[0].Caps["osd"], c.pool, ns) {
		return nil, nil
	}
	done := map[string]bool{}
	blocklistSessions := func() error {
		ss, err := c.sessions()
		if err != nil {
			return err
		}
		for _, s := range ss {
			if s.Entity != entity {
				continue
			}
			for _, a := range s.Addrs {
				if done[a] {
					continue
				}
				if err := c.blocklist(a, expire); err != nil {
					return err
				}
				done[a] = true
			}
		}
		return nil
	}
	if err := blocklistSessions(); err != nil {
		return nil, err
	}
	if _, err := c.mon(map[string]any{"prefix": "auth rm", "entity": entity}); err != nil {
		return nil, err
	}
	if err := blocklistSessions(); err != nil {
		return nil, err
	}
	if err := c.blocklisted(len(done)); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(done)), nil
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

// sessions returns every client session of every monitor (spec §3 Fence).
func (c *cluster) sessions() ([]monSession, error) {
	out, err := c.mon(map[string]any{"prefix": "mon dump", "format": "json"})
	if err != nil {
		return nil, err
	}
	var dump struct {
		Mons []struct {
			Name string `json:"name"`
		} `json:"mons"`
	}
	if err := json.Unmarshal(out, &dump); err != nil {
		return nil, fmt.Errorf("decoding mon dump: %w", err)
	}
	cmd, err := json.Marshal(map[string]any{"prefix": "sessions", "format": "json"})
	if err != nil {
		return nil, err
	}
	var all []monSession
	for _, m := range dump.Mons {
		out, info, err := c.conn.MonCommandTarget(m.Name, [][]byte{cmd})
		if err != nil {
			return nil, fmt.Errorf("sessions of mon.%s: %w (%s)", m.Name, err, strings.TrimSpace(info))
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
			return nil, fmt.Errorf("decoding the sessions of mon.%s: %w", m.Name, err)
		}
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
	return c.conn.WaitForLatestOSDMap()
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

// purge empties the volume namespace of ioctx for good: every image, with
// all its snapshots, every image in the namespace's trash, and then every
// object left. The attachments' caps (rbdconn.Caps) leave a tenant only
// snapshots of its image and data objects past its end; the rest is
// defence in depth. The caller has made sure nobody holds the volume.
func purge(ioctx *rados.IOContext, log *slog.Logger) error {
	names, err := rbd.GetImageNames(ioctx)
	if err != nil && !errors.Is(err, rbd.ErrNotFound) {
		return fmt.Errorf("listing the images: %w", err)
	}
	for _, name := range names {
		if err := purgeImage(ioctx, name, log); err != nil {
			return err
		}
	}
	trash, err := rbd.GetTrashList(ioctx)
	if err != nil && !errors.Is(err, rbd.ErrNotFound) {
		return fmt.Errorf("listing the trash: %w", err)
	}
	for _, ti := range trash {
		if err := rbd.TrashRemove(ioctx, ti.Id, true); err != nil && !errors.Is(err, rbd.ErrNotFound) {
			return fmt.Errorf("removing image %s from the trash: %w", ti.Id, err)
		}
	}
	var objects []string
	if err := ioctx.ListObjects(func(oid string) { objects = append(objects, oid) }); err != nil {
		return fmt.Errorf("listing the namespace's objects: %w", err)
	}
	for _, oid := range objects {
		if err := ioctx.Delete(oid); err != nil && !errors.Is(err, rados.ErrNotFound) {
			return fmt.Errorf("removing object %s: %w", oid, err)
		}
	}
	return nil
}

// purgeImage removes image name and its snapshots. A snapshot librbd
// cannot remove (one with clones, or a bogus header entry) is logged, and
// the image's removal then fails.
func purgeImage(ioctx *rados.IOContext, name string, log *slog.Logger) error {
	img, err := rbd.OpenImage(ioctx, name, rbd.NoSnapshot)
	if errors.Is(err, rbd.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("opening image %s: %w", name, err)
	}
	snaps, err := img.GetSnapshotNames()
	if err != nil {
		_ = img.Close()
		return fmt.Errorf("listing the snapshots of image %s: %w", name, err)
	}
	for _, s := range snaps {
		snap := img.GetSnapshot(s.Name)
		if protected, err := snap.IsProtected(); err == nil && protected {
			if err := snap.Unprotect(); err != nil {
				log.Warn("unprotecting a snapshot", "image", name, "snapshot", s.Name, "error", err)
			}
		}
		if err := snap.Remove(); err != nil && !errors.Is(err, rbd.ErrNotFound) {
			log.Warn("removing a snapshot", "image", name, "snapshot", s.Name, "error", err)
		}
	}
	if err := img.Close(); err != nil {
		return err
	}
	if err := rbd.RemoveImage(ioctx, name); err != nil && !errors.Is(err, rbd.ErrNotFound) {
		return fmt.Errorf("removing image %s: %w", name, err)
	}
	return nil
}
