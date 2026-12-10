// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package vhostblk is a minimal vhost-user-blk frontend for tests: it reads
// a volume through a vhost-user-blk socket as a hypervisor would, without a
// hypervisor. It speaks just enough of the vhost-user protocol (QEMU
// docs/interop/vhost-user.rst) and of a split virtqueue (VIRTIO 1.2 §2.7) to
// issue virtio-blk reads, writes and flushes (VIRTIO 1.2 §5.2.6), one at a
// time. Not for production use.
package vhostblk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// vhost-user requests.
const (
	reqGetFeatures  = 1
	reqSetFeatures  = 2
	reqSetOwner     = 3
	reqSetMemTable  = 5
	reqSetVringNum  = 8
	reqSetVringAddr = 9
	reqSetVringBase = 10
	reqSetVringKick = 12
	reqSetVringCall = 13

	flagVersion = 0x1
	flagReply   = 0x4
)

// featureVersion1 is VIRTIO_F_VERSION_1, the only feature the client acks.
// Without VHOST_USER_F_PROTOCOL_FEATURES the backend enables the ring when
// it is kicked.
const featureVersion1 = uint64(1) << 32

// The virtqueue's layout in the shared region, whose guest-physical address
// is 0: an offset is a guest-physical address.
const (
	queueSize = 8
	memSize   = 2 << 20
	offDesc   = 0x0000
	offAvail  = 0x1000
	offUsed   = 0x2000
	offHeader = 0x3000
	offStatus = 0x3100
	offData   = 0x10000
	// MaxRead is the most one ReadAt or WriteAt transfers.
	MaxRead = memSize - offData

	descFlagNext  = 1
	descFlagWrite = 2

	blkTypeIn    = 0
	blkTypeOut   = 1
	blkTypeFlush = 4
	sectorSize   = 512
	statusOK     = 0
	statusUnset  = 0xff
)

// ErrBroken: a request timed out, and the backend may still complete it in
// the shared memory; the client takes no further requests.
var ErrBroken = errors.New("vhostblk: a read timed out; the client is broken")

// ErrClosed: the client is closed.
var ErrClosed = errors.New("vhostblk: the client is closed")

// Client is a connected frontend with one request queue. It is not safe
// for concurrent use.
type Client struct {
	conn       *net.UnixConn
	mem        []byte
	memFD      int
	kick, call int
	avail      uint16
	used       uint16
	timeout    time.Duration
	broken     bool
}

// Dial connects to the vhost-user-blk socket at path and sets up queue 0.
// timeout bounds the connect, each protocol message and each read.
func Dial(path string, timeout time.Duration) (*Client, error) {
	d := net.Dialer{Timeout: timeout}
	nc, err := d.Dial("unix", path)
	if err != nil {
		return nil, err
	}
	c := &Client{conn: nc.(*net.UnixConn), memFD: -1, kick: -1, call: -1, timeout: timeout}
	if err := c.setup(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

func (c *Client) setup() error {
	var err error
	if c.memFD, err = unix.MemfdCreate("vhostblk", unix.MFD_CLOEXEC); err != nil {
		return fmt.Errorf("memfd_create: %w", err)
	}
	if err := unix.Ftruncate(c.memFD, memSize); err != nil {
		return fmt.Errorf("ftruncate: %w", err)
	}
	if c.mem, err = unix.Mmap(c.memFD, 0, memSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED); err != nil {
		return fmt.Errorf("mmap: %w", err)
	}
	if c.kick, err = unix.Eventfd(0, unix.EFD_CLOEXEC); err != nil {
		return fmt.Errorf("eventfd: %w", err)
	}
	if c.call, err = unix.Eventfd(0, unix.EFD_CLOEXEC|unix.EFD_NONBLOCK); err != nil {
		return fmt.Errorf("eventfd: %w", err)
	}

	if err := c.send(reqSetOwner, nil, nil); err != nil {
		return err
	}
	features, err := c.getU64(reqGetFeatures)
	if err != nil {
		return err
	}
	if features&featureVersion1 == 0 {
		return fmt.Errorf("the backend does not offer VIRTIO_F_VERSION_1 (features %#x)", features)
	}
	if err := c.send(reqSetFeatures, u64(featureVersion1), nil); err != nil {
		return err
	}

	base := uint64(uintptr(unsafe.Pointer(&c.mem[0])))
	// VhostUserMemory: nregions, padding, then one region: guest address,
	// size, the frontend's user address, mmap offset.
	table := make([]byte, 8+32)
	binary.LittleEndian.PutUint32(table[0:], 1)
	binary.LittleEndian.PutUint64(table[8:], 0)
	binary.LittleEndian.PutUint64(table[16:], memSize)
	binary.LittleEndian.PutUint64(table[24:], base)
	binary.LittleEndian.PutUint64(table[32:], 0)
	if err := c.send(reqSetMemTable, table, []int{c.memFD}); err != nil {
		return err
	}
	if err := c.send(reqSetVringNum, vringState(0, queueSize), nil); err != nil {
		return err
	}
	if err := c.send(reqSetVringBase, vringState(0, 0), nil); err != nil {
		return err
	}
	// VhostUserVringAddr: index, flags, then the user addresses of the
	// descriptor table, the used ring and the available ring, and the log.
	addr := make([]byte, 40)
	binary.LittleEndian.PutUint64(addr[8:], base+offDesc)
	binary.LittleEndian.PutUint64(addr[16:], base+offUsed)
	binary.LittleEndian.PutUint64(addr[24:], base+offAvail)
	if err := c.send(reqSetVringAddr, addr, nil); err != nil {
		return err
	}
	if err := c.send(reqSetVringCall, u64(0), []int{c.call}); err != nil {
		return err
	}
	return c.send(reqSetVringKick, u64(0), []int{c.kick})
}

// ReadAt reads len(p) bytes at byte offset off. Both must be multiples of
// 512, and len(p) at most MaxRead. After a request times out, every request
// is ErrBroken; after Close, ErrClosed.
func (c *Client) ReadAt(p []byte, off int64) (int, error) {
	if err := c.request(blkTypeIn, len(p), off); err != nil {
		return 0, err
	}
	return copy(p, c.mem[offData:offData+len(p)]), nil
}

// WriteAt writes p at byte offset off, under the same rules as ReadAt. The
// backend may keep the data in its cache until Flush.
func (c *Client) WriteAt(p []byte, off int64) (int, error) {
	if c.mem != nil && len(p) <= MaxRead {
		copy(c.mem[offData:], p)
	}
	if err := c.request(blkTypeOut, len(p), off); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Flush makes the writes before it durable.
func (c *Client) Flush() error { return c.request(blkTypeFlush, 0, 0) }

// request issues one virtio-blk request of type typ over n bytes of the
// data buffer at byte offset off, and waits for it.
func (c *Client) request(typ uint32, n int, off int64) error {
	if c.mem == nil {
		return ErrClosed
	}
	if c.broken {
		return ErrBroken
	}
	if typ != blkTypeFlush && (off%sectorSize != 0 || n%sectorSize != 0 || n == 0 || n > MaxRead) {
		return fmt.Errorf("vhostblk: unaligned or oversized request of %d bytes at %d", n, off)
	}
	le := binary.LittleEndian
	// virtio_blk_outhdr: type, reserved, sector.
	le.PutUint32(c.mem[offHeader:], typ)
	le.PutUint32(c.mem[offHeader+4:], 0)
	le.PutUint64(c.mem[offHeader+8:], uint64(off/sectorSize))
	c.mem[offStatus] = statusUnset
	if typ == blkTypeFlush {
		c.desc(0, offHeader, 16, descFlagNext, 1)
		c.desc(1, offStatus, 1, descFlagWrite, 0)
	} else {
		// The device writes the buffer of a read, and reads that of a write.
		var data uint16 = descFlagNext
		if typ == blkTypeIn {
			data |= descFlagWrite
		}
		c.desc(0, offHeader, 16, descFlagNext, 1)
		c.desc(1, offData, uint32(n), data, 2)
		c.desc(2, offStatus, 1, descFlagWrite, 0)
	}

	// The available ring: flags, idx, ring[queueSize]. Publish the head,
	// then the index (flags 0, idx in the high half of the word).
	le.PutUint16(c.mem[offAvail+4+2*int(c.avail%queueSize):], 0)
	c.avail++
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&c.mem[offAvail])), uint32(c.avail)<<16)
	if _, err := unix.Write(c.kick, u64(1)); err != nil {
		return fmt.Errorf("kicking the queue: %w", err)
	}

	// The used ring: flags, idx, then {id, len} elements.
	deadline := time.Now().Add(c.timeout)
	for {
		idx := uint16(atomic.LoadUint32((*uint32)(unsafe.Pointer(&c.mem[offUsed]))) >> 16)
		if idx != c.used {
			c.used = idx
			break
		}
		if time.Now().After(deadline) {
			c.broken = true
			return fmt.Errorf("vhostblk: the backend did not complete the request in time: %w", ErrBroken)
		}
		time.Sleep(time.Millisecond)
	}
	if s := c.mem[offStatus]; s != statusOK {
		return fmt.Errorf("vhostblk: the request (type %d) at %d failed with virtio-blk status %d", typ, off, s)
	}
	return nil
}

// desc writes descriptor i: guest address, length, flags, next.
func (c *Client) desc(i int, addr uint64, length uint32, flags, next uint16) {
	d := c.mem[offDesc+16*i:]
	binary.LittleEndian.PutUint64(d[0:], addr)
	binary.LittleEndian.PutUint32(d[8:], length)
	binary.LittleEndian.PutUint16(d[12:], flags)
	binary.LittleEndian.PutUint16(d[14:], next)
}

// Close disconnects; the backend drops the queue. A second Close does
// nothing.
func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	if c.mem != nil {
		_ = unix.Munmap(c.mem)
		c.mem = nil
	}
	for _, fd := range []int{c.memFD, c.kick, c.call} {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
	}
	c.memFD, c.kick, c.call = -1, -1, -1
	return err
}

// send writes one vhost-user message, with fds as SCM_RIGHTS.
func (c *Client) send(req uint32, payload []byte, fds []int) error {
	msg := make([]byte, 12+len(payload))
	binary.LittleEndian.PutUint32(msg[0:], req)
	binary.LittleEndian.PutUint32(msg[4:], flagVersion)
	binary.LittleEndian.PutUint32(msg[8:], uint32(len(payload)))
	copy(msg[12:], payload)
	var oob []byte
	if len(fds) > 0 {
		oob = unix.UnixRights(fds...)
	}
	if err := c.conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		return err
	}
	if _, _, err := c.conn.WriteMsgUnix(msg, oob, nil); err != nil {
		return fmt.Errorf("vhost-user request %d: %w", req, err)
	}
	return nil
}

// getU64 sends a request without payload and reads its u64 reply.
func (c *Client) getU64(req uint32) (uint64, error) {
	if err := c.send(req, nil, nil); err != nil {
		return 0, err
	}
	reply := make([]byte, 12+8)
	if _, err := io.ReadFull(c.conn, reply); err != nil {
		return 0, fmt.Errorf("vhost-user reply to %d: %w", req, err)
	}
	le := binary.LittleEndian
	if le.Uint32(reply[0:]) != req || le.Uint32(reply[4:])&flagReply == 0 || le.Uint32(reply[8:]) != 8 {
		return 0, fmt.Errorf("vhost-user: unexpected reply header % x to request %d", reply[:12], req)
	}
	return le.Uint64(reply[12:]), nil
}

func vringState(index, num uint32) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint32(b[0:], index)
	binary.LittleEndian.PutUint32(b[4:], num)
	return b
}

func u64(v uint64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, v)
	return b
}
