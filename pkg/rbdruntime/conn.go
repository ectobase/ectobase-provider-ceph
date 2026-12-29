// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"
)

// cluster is the provider's connection to Ceph. When the connection is
// blocklisted (every OSD answers -108, ESHUTDOWN, for good) it is replaced:
// a new librados client has a new address. Calls and I/O contexts that
// still use the old one keep it until they end.
type cluster struct {
	cfg     Config
	pool    string
	monHost string
	fsid    string
	log     *slog.Logger

	// recovering serializes recover.
	recovering sync.Mutex
	// bg counts the work background started; close waits for it.
	bg sync.WaitGroup
	// mu guards cur and the sessions' refs.
	mu  sync.Mutex
	cur *session

	// expiryMu guards expiry, the last blocklistExpiry read, and
	// expiryAt, when it was read.
	expiryMu sync.Mutex
	expiry   blocklistExpiry
	expiryAt time.Time

	// fenceExpire is how long fence obligations' entries are added for:
	// the package's fenceExpire, which a test may shorten.
	fenceExpire time.Duration

	// homeMu guards home, where the cluster's fence record lives
	// (claimHome).
	homeMu sync.Mutex
	home   fenceHome

	// monSessionsHook, a test hook, filters what monitor name answers.
	monSessionsHook func(name string, ss []monSession) []monSession
}

// session is one librados client.
type session struct {
	conn *rados.Conn
	// self is its global id: the provider's own watch on an image is never
	// a holder's.
	self uint64
	// addr is its address (ip:port/nonce).
	addr string
	// refs counts its users; a retired session shuts down with the last.
	refs    int
	retired bool
}

func dialCluster(cfg Config) (*cluster, error) {
	s, err := dial(cfg)
	if err != nil {
		return nil, err
	}
	c := &cluster{cfg: cfg, pool: cfg.Pool, log: cfg.Log, cur: s, fenceExpire: fenceExpire}
	if c.fsid, err = s.conn.GetFSID(); err == nil {
		c.monHost, err = s.conn.GetConfigOption("mon_host")
	}
	if err != nil {
		s.conn.Shutdown()
		return nil, err
	}
	return c, nil
}

// dial connects a new librados client as cfg.User and checks that it
// reaches the pool.
func dial(cfg Config) (*session, error) {
	conn, err := rados.NewConnWithUser(cfg.User)
	if err != nil {
		return nil, err
	}
	err = conn.ReadConfigFile(cfg.ConfPath)
	for _, o := range [][2]string{{"keyring", cfg.KeyringPath}, {"client_mount_timeout", "30"}, {"rados_mon_op_timeout", "30"}, {"rados_osd_op_timeout", "30"}} {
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
	s := &session{conn: conn, self: conn.GetInstanceID()}
	s.addr, err = conn.GetAddrs()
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
	return s, nil
}

// acquire returns the current session; release it.
func (c *cluster) acquire() *session {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cur.refs++
	return c.cur
}

func (c *cluster) release(s *session) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s.refs--
	if s.retired && s.refs == 0 {
		s.conn.Shutdown()
	}
}

// retire shuts s down once its last user released it. The caller holds mu.
func (s *session) retire() {
	s.retired = true
	if s.refs == 0 {
		s.conn.Shutdown()
	}
}

// background runs fn on an I/O context of its own on namespace ns, in a
// goroutine: the context, and the connection under it, last until fn
// returns, whether or not its caller still waits for it. close waits for
// every fn.
func (c *cluster) background(ns string, fn func(*rados.IOContext)) error {
	io, err := c.ioctx(ns)
	if err != nil {
		return err
	}
	c.bg.Add(1)
	go func() {
		defer c.bg.Done()
		defer io.Destroy()
		fn(io.IOContext)
	}()
	return nil
}

// close shuts the connection down once its users are done.
func (c *cluster) close() {
	c.bg.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.cur.retired {
		c.cur.retire()
	}
}

// self is the current connection's global id; addr its address.
func (c *cluster) self() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur.self
}

func (c *cluster) addr() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur.addr
}

// withConn runs fn on the current connection.
func (c *cluster) withConn(fn func(*rados.Conn) error) error {
	s := c.acquire()
	defer c.release(s)
	return fn(s.conn)
}

// ioContext is an I/O context on one of the cluster's connections.
type ioContext struct {
	*rados.IOContext
	release func()
}

// Destroy destroys the I/O context and releases its connection.
func (x *ioContext) Destroy() {
	x.IOContext.Destroy()
	x.release()
}

// ioctx returns an I/O context on the pool in namespace ns ("" is the
// default namespace). Destroy it.
func (c *cluster) ioctx(ns string) (*ioContext, error) {
	s := c.acquire()
	io, err := s.conn.OpenIOContext(c.pool)
	if err != nil {
		c.release(s)
		return nil, err
	}
	io.SetNamespace(ns)
	return &ioContext{IOContext: io, release: func() { c.release(s) }}, nil
}

// isBlocklisted reports whether err is librados' answer to a blocklisted
// client: ESHUTDOWN (Ceph's EBLOCKLISTED).
func isBlocklisted(err error) bool { return errno(err) == int(syscall.ESHUTDOWN) }

// probe does an OSD operation: it fails when the connection cannot reach
// the pool, or is blocklisted.
func (c *cluster) probe() error {
	io, err := c.ioctx(systemNamespace)
	if err != nil {
		return err
	}
	defer io.Destroy()
	if _, err := io.Stat("probe"); err != nil && !errors.Is(err, rados.ErrNotFound) {
		return fmt.Errorf("an OSD operation failed: %w", err)
	}
	return nil
}

// recover replaces the connection if it is blocklisted, and reports
// whether it did. A call that saw a blocklisted answer calls it; the
// calls after it use the new connection.
func (c *cluster) recover() (bool, error) {
	c.recovering.Lock()
	defer c.recovering.Unlock()
	if err := c.probe(); !isBlocklisted(err) {
		return false, nil
	}
	s, err := dial(c.cfg)
	if err != nil {
		return false, fmt.Errorf("reconnecting after a blocklist: %w", err)
	}
	c.mu.Lock()
	old := c.cur
	c.cur = s
	old.retire()
	c.mu.Unlock()
	c.log.Warn("the provider's connection was blocklisted; reconnected", "old", old.addr, "new", s.addr)
	return true, nil
}
