//go:build simtest

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// The stand-in for one mapping of the kernel client, and for the VM that writes to it: a
// process of its own, the test binary run again. It gets what the kernel gets of a
// credential (its key, the monitors, the image and the address to state) and connects from
// the address of its host. It has no other right on the cluster. So a host that is off is
// a killed process, one without a network a stopped one, and what Ceph answers it is what
// Ceph answers the credential.

// simClientEnv makes the test binary such a process.
const simClientEnv = "ECTOBASE_SIM_CLIENT"

func init() {
	if os.Getenv(simClientEnv) == "" {
		return
	}
	if err := simClientMain(); err != nil {
		fmt.Fprintln(os.Stderr, "the client:", err)
		os.Exit(1)
	}
	os.Exit(0)
}

// A disk of a VM is written in blocks that say who wrote them. The first slots of the disk
// are written once by each holder, when it starts, so a later write of an older one stays.
// The others are written in turn as long as the holder runs.
const (
	slotSize   = 4096
	firstSlots = 8
	slots      = 2 * firstSlots
	writePause = 20 * time.Millisecond
	// mapLimit is how long a client may take to get its image.
	mapLimit = 20 * time.Second
)

// mark says who wrote a block: the holders of a disk are counted in the order in which they
// began to write, and each counts its writes.
type mark struct{ Holder, Write uint64 }

func (m mark) String() string { return fmt.Sprintf("write %d of holder %d", m.Write, m.Holder) }

func (m mark) before(o mark) bool {
	return m.Holder < o.Holder || m.Holder == o.Holder && m.Write < o.Write
}

const blockMagic = 0x6563746f73696d31

func (m mark) block() []byte {
	b := make([]byte, slotSize)
	for i, v := range []uint64{blockMagic, m.Holder, m.Write} {
		binary.LittleEndian.PutUint64(b[8*i:], v)
	}
	binary.LittleEndian.PutUint32(b[24:], crc32.ChecksumIEEE(b[:24]))
	return b
}

// markOf is the mark of block b; none of a block that nobody wrote.
func markOf(b []byte) (mark, error) {
	if !slices.ContainsFunc(b, func(c byte) bool { return c != 0 }) {
		return mark{}, nil
	}
	if binary.LittleEndian.Uint64(b) != blockMagic || crc32.ChecksumIEEE(b[:24]) != binary.LittleEndian.Uint32(b[24:]) {
		return mark{}, errors.New("a block that no holder wrote")
	}
	return mark{binary.LittleEndian.Uint64(b[8:]), binary.LittleEndian.Uint64(b[16:])}, nil
}

// clientSpec is what the process is told first.
type clientSpec struct {
	User, Key, MonHost, FSID, Pool, Namespace, Image string
	ReadOnly                                         bool
}

// clientCall is a request to the process, and clientSays an answer (of Call, 0 for none) or
// news of its writer.
type clientCall struct {
	Call   int
	Do     string
	Holder uint64
}

type clientSays struct {
	Call int
	// Errno and Error are why a request failed.
	Errno int
	Error string
	// Of the first answer: what Ceph knows the client by, and the image's size and objects.
	Addr, Objects string
	ID, Size      uint64
	// Wrote is a write that Ceph acknowledged, in Slot; Refused counts those that it
	// refused since the process began.
	Wrote   mark
	Slot    int
	Refused int
}

// errnoOf is the errno that go-ceph's err stands for, or EIO.
func errnoOf(err error) int {
	var code interface{ ErrorCode() int }
	if errors.As(err, &code) {
		return max(code.ErrorCode(), -code.ErrorCode())
	}
	return int(syscall.EIO)
}

// mappedImage is the state of the process.
type mappedImage struct {
	ioctx *rados.IOContext
	image *rbd.Image
	info  *rbd.ImageInfo

	say sync.Mutex
	out *json.Encoder

	// writing is held during a write; on says whether the VM writes.
	writing sync.Mutex
	on      bool
	last    mark
	refused int
	// cut: Ceph said that the client is blocklisted.
	cut bool
}

func (c *mappedImage) tell(s clientSays) {
	c.say.Lock()
	defer c.say.Unlock()
	_ = c.out.Encode(s)
}

func simClientMain() error {
	in := json.NewDecoder(bufio.NewReader(os.Stdin))
	c := &mappedImage{out: json.NewEncoder(os.Stdout)}
	var spec clientSpec
	if err := in.Decode(&spec); err != nil {
		return err
	}
	first, err := c.open(spec)
	if err != nil {
		first = clientSays{Errno: errnoOf(err), Error: err.Error()}
	}
	c.tell(first)
	if err != nil {
		return nil
	}
	go c.write()
	for {
		var call clientCall
		if err := in.Decode(&call); err != nil {
			return nil // the host is gone
		}
		err := c.do(call)
		says := clientSays{Call: call.Call}
		if err != nil {
			says.Errno, says.Error = errnoOf(err), err.Error()
		}
		c.tell(says)
		if call.Do == doClose {
			return nil
		}
	}
}

func (c *mappedImage) open(s clientSpec) (clientSays, error) {
	conn, err := rados.NewConnWithUser(s.User)
	if err != nil {
		return clientSays{}, err
	}
	for _, o := range [][2]string{{"mon_host", s.MonHost}, {"fsid", s.FSID}, {"key", s.Key}, {"client_mount_timeout", "20"},
		// As the kernel client: no write is acknowledged before Ceph has it, and nobody else is
		// put on the blocklist, for which the credential has no right either.
		{"rbd_cache", "false"}, {"rbd_blocklist_on_break_lock", "false"}} {
		if err := conn.SetConfigOption(o[0], o[1]); err != nil {
			return clientSays{}, fmt.Errorf("%s: %w", o[0], err)
		}
	}
	if err := conn.Connect(); err != nil {
		return clientSays{}, fmt.Errorf("connecting: %w", err)
	}
	addr, err := conn.GetAddrs()
	if err != nil {
		return clientSays{}, err
	}
	if c.ioctx, err = conn.OpenIOContext(s.Pool); err != nil {
		return clientSays{}, err
	}
	c.ioctx.SetNamespace(s.Namespace)
	if s.ReadOnly {
		c.image, err = rbd.OpenImageReadOnly(c.ioctx, s.Image, rbd.NoSnapshot)
	} else {
		c.image, err = rbd.OpenImage(c.ioctx, s.Image, rbd.NoSnapshot)
	}
	if err != nil {
		return clientSays{}, fmt.Errorf("opening the image: %w", err)
	}
	if !s.ReadOnly {
		// krbd's exclusive option: a lock that somebody has is not waited for, and one of a
		// client that is gone is not taken from it, as the credential cannot blocklist it.
		if owners, err := c.image.LockGetOwners(); err != nil && errnoOf(err) != int(syscall.ENOENT) {
			return clientSays{}, fmt.Errorf("the lock's owners: %w", err)
		} else if len(owners) > 0 {
			return clientSays{Errno: int(syscall.EROFS), Error: "the image's exclusive lock is held by " + owners[0].Owner}, nil
		}
		if err := c.image.LockAcquire(rbd.LockModeExclusive); err != nil {
			return clientSays{}, fmt.Errorf("the exclusive lock: %w", err)
		}
	}
	if c.info, err = c.image.Stat(); err != nil {
		return clientSays{}, err
	}
	return clientSays{Addr: addr, ID: conn.GetInstanceID(), Size: c.info.Size, Objects: c.info.Block_name_prefix}, nil
}

// What the process is asked for.
const (
	// The VM runs as Holder, or no more: every write is answered then.
	doStart = "start"
	doStop  = "stop"
	// Ceph is asked for a block.
	doProbe = "probe"
	// A write that the kernel had sent before the host was cut off reaches Ceph now.
	doLate = "late"
	// The mapping is given up, with its lock.
	doClose = "close"
)

func (c *mappedImage) do(call clientCall) error {
	switch call.Do {
	case doStart:
		c.writing.Lock()
		defer c.writing.Unlock()
		c.on = true
		if c.last.Holder == 0 {
			c.last.Holder = call.Holder
		}
		return nil
	case doStop:
		c.writing.Lock()
		defer c.writing.Unlock()
		c.on = false
		return nil
	case doProbe:
		if _, err := c.ioctx.Read(c.object(), make([]byte, 1), 0); err != nil && !errors.Is(err, rados.ErrNotFound) {
			return err
		}
		return nil
	case doLate:
		c.writing.Lock()
		defer c.writing.Unlock()
		return c.late()
	case doClose:
		if c.cut {
			return nil // there is nothing that it could give back
		}
		return c.image.Close()
	}
	return fmt.Errorf("unknown request %q", call.Do)
}

// object is the first of the image's.
func (c *mappedImage) object() string { return c.info.Block_name_prefix + ".0000000000000000" }

// late writes to a slot that a holder writes only once. It asks for no lock: the kernel
// did that before it sent the request.
func (c *mappedImage) late() error {
	c.last.Write++
	return c.put(int(c.last.Write)%firstSlots, func(b []byte, off int64) error { return c.ioctx.Write(c.object(), b, uint64(off)) })
}

// put writes the last mark to slot, and says how that ended.
func (c *mappedImage) put(slot int, write func([]byte, int64) error) error {
	err := write(c.last.block(), int64(slot)*slotSize)
	if err == nil {
		c.tell(clientSays{Wrote: c.last, Slot: slot, Refused: c.refused})
		return nil
	}
	c.cut = c.cut || errnoOf(err) == int(syscall.ESHUTDOWN)
	c.refused++
	c.tell(clientSays{Refused: c.refused})
	return err
}

// write is the VM. Once Ceph refused the client, the requests go on: those that the kernel
// had sent, and has no answer to.
func (c *mappedImage) write() {
	for ; ; time.Sleep(writePause) {
		c.writing.Lock()
		switch {
		case !c.on:
		case c.cut:
			_ = c.late()
		default:
			slot := int(c.last.Write)
			if slot >= firstSlots {
				slot = firstSlots + slot%firstSlots
			}
			c.last.Write++
			_ = c.put(slot, func(b []byte, off int64) error { _, err := c.image.WriteAt(b, off); return err })
		}
		c.writing.Unlock()
	}
}

// simClient is the process as its host sees it.
type simClient struct {
	clientSays // the first answer
	cmd        *exec.Cmd
	stdin      io.WriteCloser
	// ended is closed when the process is gone.
	ended chan struct{}

	disk *disk
	// holder is its number at the disk, once it wrote; stopped: SIGSTOP.
	holder uint64

	mu      sync.Mutex
	calls   int
	waiting map[int]chan clientSays
	refused atomic.Int64
}

// clientError is why the process could not do what it was asked for.
type clientError struct {
	errno syscall.Errno
	text  string
}

func (e *clientError) Error() string { return e.text + " (" + e.errno.Error() + ")" }
func (e *clientError) Unwrap() error { return e.errno }

var errClientGone = errors.New("the kernel client is gone")

// startClient starts the process for spec on the host with address, and waits until it has
// the image. env makes the process come from there.
func startClient(d *disk, conn rbdconn.Connection, readOnly bool, env []string) (*simClient, error) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append([]string{simClientEnv + "=1", "PATH=" + os.Getenv("PATH"), "HOME=/nonexistent", "CEPH_CONF=/dev/null"}, env...)
	cmd.Stderr = os.Stderr
	// It does not outlive the test.
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	c := &simClient{cmd: cmd, stdin: stdin, ended: make(chan struct{}), disk: d, waiting: map[int]chan clientSays{}}
	first := make(chan clientSays, 1)
	c.waiting[0] = first
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	go c.listen(json.NewDecoder(stdout))
	if err := json.NewEncoder(stdin).Encode(clientSpec{User: conn.User, Key: conn.Key, MonHost: conn.MonHost, FSID: conn.FSID,
		Pool: conn.Pool, Namespace: conn.Namespace, Image: conn.Image, ReadOnly: readOnly}); err != nil {
		c.kill()
		return nil, err
	}
	select {
	case c.clientSays = <-first:
	case <-c.ended:
		return nil, errClientGone
	case <-time.After(mapLimit):
		c.kill()
		return nil, fmt.Errorf("the client %s did not get the image within %v", conn.User, mapLimit)
	}
	if c.Errno != 0 {
		c.kill()
		return nil, &clientError{syscall.Errno(c.Errno), c.Error}
	}
	c.Addr = strings.Trim(c.Addr, "[]")
	return c, nil
}

func (c *simClient) listen(in *json.Decoder) {
	for {
		var s clientSays
		if err := in.Decode(&s); err != nil {
			break
		}
		switch {
		case s.Wrote.Holder != 0:
			c.disk.wrote(s.Slot, s.Wrote)
		case s.Refused > 0:
			c.refused.Store(int64(s.Refused))
		default:
			c.mu.Lock()
			if w := c.waiting[s.Call]; w != nil {
				w <- s
				delete(c.waiting, s.Call)
			}
			c.mu.Unlock()
		}
	}
	_ = c.cmd.Wait()
	close(c.ended)
}

// ask has the process do what, and waits for its answer for at most limit, or without one.
func (c *simClient) ask(what string, limit time.Duration) error {
	answer := make(chan clientSays, 1)
	c.mu.Lock()
	c.calls++
	call := clientCall{Call: c.calls, Do: what, Holder: c.holder}
	c.waiting[call.Call] = answer
	err := json.NewEncoder(c.stdin).Encode(call)
	c.mu.Unlock()
	if err != nil {
		return errClientGone
	}
	var late <-chan time.Time
	if limit > 0 {
		late = time.After(limit)
	}
	select {
	case s := <-answer:
		if s.Errno != 0 {
			return &clientError{syscall.Errno(s.Errno), s.Error}
		}
		return nil
	case <-c.ended:
		return errClientGone
	case <-late:
		return fmt.Errorf("the client has no answer to %q after %v", what, limit)
	}
}

// kill ends the process, and with it all that it had sent.
func (c *simClient) kill() {
	_ = c.cmd.Process.Kill()
	<-c.ended
}

// loseNetwork stops the process: what it sent stays on its way, and it learns nothing.
// findNetwork has it go on.
func (c *simClient) loseNetwork() error { return c.cmd.Process.Signal(syscall.SIGSTOP) }
func (c *simClient) findNetwork() error { return c.cmd.Process.Signal(syscall.SIGCONT) }
