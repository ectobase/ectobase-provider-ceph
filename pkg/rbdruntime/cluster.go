// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"fmt"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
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
	if c.fsid, err = conn.GetFSID(); err == nil {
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
