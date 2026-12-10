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

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

const (
	// ImageName is every volume's image, in the volume's namespace.
	ImageName = "disk"
	// imageFeatures are the features of every volume's image (spec §3).
	imageFeatures = rbd.FeatureLayering | rbd.FeatureExclusiveLock | rbd.FeatureObjectMap | rbd.FeatureFastDiff
)

func (c *cluster) namespaceExists(ns string) (bool, error) {
	ioctx, err := c.ioctx("")
	if err != nil {
		return false, err
	}
	defer ioctx.Destroy()
	return rbd.NamespaceExists(ioctx.IOContext, ns)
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

// ensureUser creates attachment id's cephx user with caps on the image
// imageID in namespace ns (rbdconn.Caps), or returns the key of the one that
// exists with the same caps (spec §3). Its errors never contain the key.
func (c *cluster) ensureUser(attachmentID, ns, imageID string, readOnly bool) (string, error) {
	return c.ensureEntity("client."+rbdconn.User(attachmentID), ns, imageID, readOnly)
}

// ensureEntity is ensureUser for any entity name.
func (c *cluster) ensureEntity(entity, ns, imageID string, readOnly bool) (string, error) {
	mon, osd := rbdconn.Caps(c.pool, ns, ImageName, imageID, readOnly)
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
	return c.revokeEntity("client."+rbdconn.User(attachmentID), ns, expire)
}

// revokeEntity is revokeUser for any entity name.
func (c *cluster) revokeEntity(entity, ns string, expire time.Duration) ([]string, error) {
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
		var out []byte
		var info string
		err := c.withConn(func(conn *rados.Conn) error {
			var err error
			out, info, err = conn.MonCommandTarget(m.Name, [][]byte{cmd})
			return err
		})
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
