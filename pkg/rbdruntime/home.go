// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"syscall"

	"github.com/ceph/go-ceph/rados"
)

// The fence record's home. The OSD blocklist is one per Ceph cluster, and
// so is the fence obligations' record: every VolumePool's provider on one
// cluster keeps its obligations in the same object, under the same lock,
// so no provider removes an entry another one owes. The record lives in
// one pool of the cluster (Config.FenceRecordPool), in systemNamespace,
// named after the cluster's FSID. Which pool that is, is claimed once per
// cluster in the monitors, by a compare-and-swap: the caps of the cephx
// entity fenceRecordEntity name the FSID and the pool's id, and `auth add`
// creates the entity, or answers 0 when it exists with the same caps, or
// EINVAL when it exists with others (AuthMonitor). The monitors serialize
// it: of two providers that claim different pools, one wins, and the other
// serves nothing. Pool ids are never reused, so a pool deleted and
// created again under the same name is not the home.
//
// The entity has no key anyone uses and its only cap names a command that
// does not exist: it grants nothing.

// fenceRecordEntity is the cephx entity whose caps claim the fence record's
// home.
const fenceRecordEntity = "client.ectobase-fence-record"

// fenceRecordCommand is the command its mon cap names: the claim.
const fenceRecordCommand = "ectobase-fence-record"

var fenceRecordCap = regexp.MustCompile(`^allow command "` + fenceRecordCommand + ` fsid=([0-9a-f-]+) pool-id=([0-9]+)"$`)

// fenceHome is where the cluster's fence record lives.
type fenceHome struct {
	fsid   string
	poolID int64
	// oid is the record object, in systemNamespace of the pool.
	oid string
}

func (h fenceHome) caps() string {
	return fmt.Sprintf(`allow command "%s fsid=%s pool-id=%d"`, fenceRecordCommand, h.fsid, h.poolID)
}

// errFenceHome: the fence record's home is not the one this provider was
// configured with, or its claim is gone. The provider serves nothing,
// and a fence call of one that already does fails, rather than keep a record of its own over
// the cluster's one blocklist.
var errFenceHome = fmt.Errorf("%w: the cluster's fence record", errFenceNotKept)

// claimHome claims pool as the home of the cluster's fence record, or
// checks that it is the home claimed already, and sets c.home.
func (c *cluster) claimHome(pool string) error {
	var id int64
	err := c.withConn(func(conn *rados.Conn) error {
		var err error
		id, err = conn.GetPoolByName(pool)
		return err
	})
	if err != nil {
		return fmt.Errorf("the fence record's pool %s: %w", pool, err)
	}
	h := fenceHome{fsid: c.fsid, poolID: id, oid: "fence-obligations." + c.fsid}
	// The record is written before the claim, and only while no claim
	// exists: a claim proves a record was established, so a claimed home
	// without a valid record lost it (errRecordLost), and is never written
	// anew here.
	if _, err := c.claimed(); errno(err) == int(syscall.ENOENT) {
		if err := c.createRecord(h); err != nil {
			return err
		}
	} else if err != nil {
		return fmt.Errorf("%w: reading its claim (%s): %w", errFenceHome, fenceRecordEntity, err)
	}
	if err := c.ensureClaim(h); err != nil {
		return err
	}
	c.homeMu.Lock()
	c.home = h
	c.homeMu.Unlock()
	return nil
}

// ensureClaim makes h the cluster's claimed home, unless another is.
func (c *cluster) ensureClaim(h fenceHome) error {
	_, err := c.mon(map[string]any{"prefix": "auth add", "entity": fenceRecordEntity, "caps": []string{"mon", h.caps()}})
	if err == nil {
		return nil
	}
	if errno(err) != int(syscall.EINVAL) {
		return fmt.Errorf("%w: claiming its home (%s): %w", errFenceHome, fenceRecordEntity, err)
	}
	other, gerr := c.claimed()
	if gerr != nil {
		return fmt.Errorf("%w: claiming its home (%s): %w; reading the claim: %w", errFenceHome, fenceRecordEntity, err, gerr)
	}
	if other == h {
		return nil
	}
	name := "(deleted)"
	_ = c.withConn(func(conn *rados.Conn) error {
		if n, err := conn.GetPoolByID(other.poolID); err == nil {
			name = n
		}
		return nil
	})
	return fmt.Errorf("%w is in pool %s (id %d) of cluster %s, as %s claims, not in pool id %d: every VolumePool's provider of a Ceph cluster keeps its fence obligations in that one record (--fence-record-pool=%s)",
		errFenceHome, name, other.poolID, other.fsid, fenceRecordEntity, h.poolID, name)
}

// claimed reads the claim: the home fenceRecordEntity's caps name.
func (c *cluster) claimed() (fenceHome, error) {
	out, err := c.mon(map[string]any{"prefix": "auth get", "entity": fenceRecordEntity, "format": "json"})
	if err != nil {
		return fenceHome{}, err
	}
	var users []struct {
		Caps map[string]string `json:"caps"`
	}
	if err := json.Unmarshal(out, &users); err != nil || len(users) != 1 {
		return fenceHome{}, fmt.Errorf("decoding auth get %s: %v", fenceRecordEntity, err)
	}
	m := fenceRecordCap.FindStringSubmatch(users[0].Caps["mon"])
	if m == nil {
		return fenceHome{}, fmt.Errorf("%s's caps %q claim no fence record", fenceRecordEntity, users[0].Caps["mon"])
	}
	id, err := strconv.ParseInt(m[2], 10, 64)
	if err != nil {
		return fenceHome{}, err
	}
	return fenceHome{fsid: m[1], poolID: id, oid: "fence-obligations." + m[1]}, nil
}

// fenceHome returns the claimed home; set by claimHome.
func (c *cluster) fenceHome() (fenceHome, error) {
	c.homeMu.Lock()
	defer c.homeMu.Unlock()
	if c.home.oid == "" {
		return fenceHome{}, errors.New("the fence record's home is not claimed")
	}
	return c.home, nil
}

// homeIOCtx returns an I/O context on systemNamespace of the home's pool.
// Destroy it.
func (c *cluster) homeIOCtx(h fenceHome) (*ioContext, error) {
	s := c.acquire()
	name, err := s.conn.GetPoolByID(h.poolID)
	if err != nil {
		c.release(s)
		return nil, fmt.Errorf("%w: its pool id %d: %w", errFenceHome, h.poolID, err)
	}
	io, err := s.conn.OpenIOContext(name)
	if err != nil {
		c.release(s)
		return nil, fmt.Errorf("%w: its pool %s: %w", errFenceHome, name, err)
	}
	io.SetNamespace(systemNamespace)
	return &ioContext{IOContext: io, release: func() { c.release(s) }}, nil
}

// createRecord writes an empty fence record at h, unless an object is
// there already: a record another provider wrote first, or one written
// before a crash kept it from claiming its home. An object there that is
// not a valid record is errRecordLost: with no claim, only an operator
// can have deleted it, after a record was established (the lock creates
// the object only once the home is claimed).
func (c *cluster) createRecord(h fenceHome) error {
	sys, err := c.homeIOCtx(h)
	if err != nil {
		return err
	}
	defer sys.Destroy()
	b, err := json.Marshal(&obligations{Version: obligationsVersion, FSID: h.fsid})
	if err != nil {
		return err
	}
	op := rados.CreateWriteOp()
	defer op.Release()
	op.Create(rados.CreateExclusive)
	op.WriteFull(b)
	err = op.Operate(sys.IOContext, h.oid, rados.OperationNoFlag)
	if errno(err) == int(syscall.EEXIST) {
		_, _, err = readObligations(sys.IOContext, h)
		return err
	}
	if err != nil {
		return fmt.Errorf("%w: writing it: %w", errFenceHome, err)
	}
	return nil
}
