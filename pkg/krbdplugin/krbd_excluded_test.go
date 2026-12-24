// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package krbdplugin

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"golang.org/x/sys/unix"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// What krbd and Ceph do with a client that is cut off, dead, or whose mapping
// failed. The lines that start with FACT say what was seen.

// entitySession is a session of a cephx user with a monitor.
type entitySession struct {
	GID    int64  `json:"global_id"`
	Status string `json:"global_id_status"`
	Entity string `json:"entity_name"`
}

// sessionsOf are the monitor sessions of client.<user>.
func sessionsOf(t testing.TB, user string) []entitySession {
	t.Helper()
	admin, err := cephtest.Shared(t).Connect() // Not Admin: this is polled.
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Shutdown()
	out, _, err := admin.MonCommand([]byte(`{"prefix":"quorum_status","format":"json"}`))
	if err != nil {
		t.Fatal(err)
	}
	var quorum struct {
		Names []string `json:"quorum_names"`
	}
	if err := json.Unmarshal(out, &quorum); err != nil {
		t.Fatal(err)
	}
	var all []entitySession
	for _, m := range quorum.Names {
		out, info, err := admin.MonCommandTarget(m, [][]byte{[]byte(`{"prefix":"sessions","format":"json"}`)})
		if err != nil {
			t.Fatalf("the sessions of mon.%s: %v (%s)", m, err, info)
		}
		var ss []entitySession
		if err := json.Unmarshal(out, &ss); err != nil {
			t.Fatal(err)
		}
		all = append(all, ss...)
	}
	return slices.DeleteFunc(all, func(s entitySession) bool { return s.Entity != "client."+user })
}

// eventually waits until ok holds.
func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Minute); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

// dropMonSessions breaks the connections of client.<user> to the monitors, and
// everybody else's here: it then has to authenticate again, as after a partition.
func dropMonSessions(t testing.TB, user string) {
	t.Helper()
	eventually(t, "the session of "+user+" is gone, or is a new one", func() bool {
		if out, err := exec.Command("ss", "-K", "dport = :3300 or dport = :6789").CombinedOutput(); err != nil {
			t.Fatalf("ss -K: %v (%s)", err, out)
		}
		return !slices.ContainsFunc(sessionsOf(t, user), func(s entitySession) bool { return !strings.HasPrefix(s.Status, "reclaim") })
	})
}

// TestKrbdExcludedClientLetsGo: a blocklisted client whose host comes back lets go
// of its device by itself, and says it settled, with what a Fence leaves its user
// (rbdconn.ExcludedCaps), whatever it lost. Measured on Linux 6.18: with the
// monitors' caps alone, a client that lost its connections gets no ticket for the
// OSDs, and no answer.
func TestKrbdExcludedClientLetsGo(t *testing.T) {
	requireKrbd(t)
	monCmd(t, map[string]any{"prefix": "config set", "who": "osd", "name": "osd_max_markdown_count", "value": "1000"})
	c := cephtest.Shared(t)
	for _, lost := range []string{"nothing", "the OSDs", "the monitors", "both", "its tickets"} {
		t.Run("lost "+lost, func(t *testing.T) {
			const ttl = 30
			if lost == "its tickets" {
				for _, name := range []string{"auth_mon_ticket_ttl", "auth_service_ticket_ttl"} {
					monCmd(t, map[string]any{"prefix": "config set", "who": "global", "name": name, "value": strconv.Itoa(ttl)})
					t.Cleanup(func() { monCmd(t, map[string]any{"prefix": "config rm", "who": "global", "name": name}) })
				}
			}
			f := newKrbdFixture(t)
			clients, user := f.clients(t), oneMapping(t, f.n, f.att()).User
			blocklist(t, f)
			mon, osd := rbdconn.ExcludedCaps(c.Pool, f.vol, c.ImageID(t, f.vol), rbdconn.Scope{})
			monCmd(t, map[string]any{"prefix": "auth caps", "entity": "client." + user, "caps": []string{"mon", mon, "osd", osd}})
			if lost == "its tickets" {
				time.Sleep(2 * ttl * time.Second) // As long as they live, and one more life.
			}
			if lost != "nothing" && lost != "the OSDs" {
				dropMonSessions(t, user)
			}
			if lost != "nothing" && lost != "the monitors" {
				reconnect(t)
			}
			// Not at once: the client looks for a monitor at growing intervals.
			eventually(t, "Unstage answers", func() bool { _, err := f.unstage(t); return err == nil })
			f.says(t, unsure, true, clients, "of an excluded client")
			f.gone(t)
		})
	}
}

// TestKrbdForcedUnmap: what `force` does while Ceph answers nothing, with a request
// of the device under way and without one. It is UNSURE, and not settled, once the
// device is gone.
func TestKrbdForcedUnmap(t *testing.T) {
	requireKrbd(t)
	for _, waiting := range []bool{false, true} {
		t.Run(fmt.Sprintf("a request waits %v", waiting), func(t *testing.T) {
			f := newKrbdFixture(t)
			clients := f.clients(t)
			id := oneMapping(t, f.n, f.att()).ID
			writeDirect(t, f.dev, 0) // Else nobody is asked for it.
			answer := pauseOSDs(t)
			knowsThePause(t, f)
			if waiting {
				f.unavailable(t, "while Ceph does not answer")
				d := openDev(t, f.n.k.Device(id), true)
				// An open device keeps its client.
				go func() { _, _ = d.ReadAt(make([]byte, 4096), 0); _ = d.Close() }()
				eventually(t, "a read waits", func() bool {
					b, err := os.ReadFile(fmt.Sprintf("/sys/block/rbd%d/inflight", id))
					return err == nil && len(bytes.Fields(b)) == 2 && string(bytes.Fields(b)[0]) != "0"
				})
			}
			start, done := time.Now(), make(chan error, 1)
			go func() {
				done <- os.WriteFile("/sys/bus/rbd/remove_single_major", []byte(strconv.Itoa(id)+" force"), 0)
			}()
			select {
			case err := <-done:
				t.Logf("FACT a forced unmap without an answer, a request waiting %v: returned after %v, %v", waiting, time.Since(start), err)
				done <- err
			case <-time.After(15 * time.Second):
				t.Logf("FACT a forced unmap without an answer, a request waiting %v: hangs", waiting)
			}
			answer()
			if err := <-done; err != nil {
				t.Fatalf("forcing the unmap of rbd%d: %v", id, err)
			}
			eventually(t, "Unstage answers", func() bool { _, err := f.unstage(t); return err == nil })
			f.says(t, unsure, false, clients, "after a forced unmap")
			f.gone(t)
		})
	}
}

// leaveDeadOwner ends the kernel client of f's mapping as a reboot of its host
// does: it gives back neither its watch nor the image's lock. It returns the
// client's address.
func leaveDeadOwner(t *testing.T, f *krbdFixture) string {
	t.Helper()
	_, addr := verifyDevice(t, f.dev, cephtest.Shared(t).Pool, f.vol, cephtest.Image)
	// Blocklisted, it cannot unlock. The entry goes again with the device: after
	// a reboot there is none.
	monCmd(t, map[string]any{"prefix": "osd blocklist", "blocklistop": "add", "addr": addr})
	f.reboot(t)
	monCmd(t, map[string]any{"prefix": "osd blocklist", "blocklistop": "rm", "addr": addr})
	if owners := lockOwners(t, f.vol); len(owners) != 1 {
		t.Fatalf("the owners of the lock after the reboot: %v, want the dead client", owners)
	}
	return addr
}

// breakLocks breaks the image's exclusive lock, as the provider does once its owner
// is excluded.
func breakLocks(t testing.TB, vol string) {
	t.Helper()
	c := cephtest.Shared(t)
	ioctx, err := c.Admin(t).OpenIOContext(c.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	ioctx.SetNamespace(vol)
	img, err := rbd.OpenImage(ioctx, cephtest.Image, rbd.NoSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = img.Close() }()
	_, lockers, err := img.ListLockers()
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range lockers {
		if err := img.BreakLock(l.Client, l.Cookie); err != nil {
			t.Fatal(err)
		}
	}
}

// TestKrbdStageAfterARealReboot: the client of before the reboot still has the
// image's lock. krbd breaks a dead owner's lock only after it blocklisted it, which
// an attachment's user may not. So nothing maps the volume read-write, and no late
// request of the old client meets a new guest, until somebody excluded that client
// and broke its lock.
func TestKrbdStageAfterARealReboot(t *testing.T) {
	requireKrbd(t)
	f := newKrbdFixture(t)
	addr := leaveDeadOwner(t, f)
	f.ofThisBoot()
	for range 2 {
		start := time.Now()
		_, err := f.n.Stage(t.Context(), f.req)
		t.Logf("FACT Stage after a reboot, the lock with the dead client: after %v: %v", time.Since(start).Round(time.Millisecond), err)
		if err == nil {
			t.Fatal("the volume is mapped beside a client that nobody excluded")
		}
	}
	blocklistAddr(t, addr)
	breakLocks(t, f.vol)
	resp, err := f.n.Stage(t.Context(), f.req)
	if err != nil {
		t.Fatalf("Stage once the dead client is excluded: %v", err)
	}
	d := openDev(t, device(t, resp), false)
	if _, err := d.WriteAt(pattern(3), 0); err != nil {
		t.Fatal(err)
	}
	_ = d.Close()
	if _, err := f.unstage(t); err != nil {
		t.Fatal(err)
	}
	f.gone(t)
}

// cephDebugfs has a directory <fsid>.client<gid> for every ceph client of the
// kernel, from its session with the monitors to its end.
const cephDebugfs = "/sys/kernel/debug/ceph"

// watchClients reports, by a stop function, the ids of the kernel clients that
// were made since: none is missed, however short it lived.
func watchClients(t testing.TB) (stop func() []int64) {
	t.Helper()
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unix.InotifyAddWatch(fd, cephDebugfs, unix.IN_CREATE); err != nil {
		t.Fatalf("watching %s: %v", cephDebugfs, err)
	}
	return func() []int64 {
		defer func() { _ = unix.Close(fd) }()
		var gids []int64
		buf := make([]byte, 64<<10)
		for {
			n, err := unix.Read(fd, buf)
			if errors.Is(err, unix.EAGAIN) || n == 0 {
				return gids
			}
			if err != nil {
				t.Fatal(err)
			}
			for b := buf[:n]; len(b) >= unix.SizeofInotifyEvent; {
				size := int(binary.NativeEndian.Uint32(b[12:]))
				name := strings.TrimRight(string(b[unix.SizeofInotifyEvent:unix.SizeofInotifyEvent+size]), "\x00")
				if _, gid, ok := strings.Cut(name, ".client"); ok {
					if id, err := strconv.ParseInt(gid, 10, 64); err == nil {
						gids = append(gids, id)
					}
				}
				b = b[unix.SizeofInotifyEvent+size:]
			}
		}
	}
}

// TestKrbdClientsOfAFailedMap: does a mapping that fails leave a client that the
// provider may have on record, and that no statement names? Counted: how often the
// monitors list one while the Map runs. Checked: that the kernel announced every
// client the monitors listed, so that the plugin could name it, and that none is
// left once the Map returned.
func TestKrbdClientsOfAFailedMap(t *testing.T) {
	requireKrbd(t)
	const rounds = 10
	for _, c := range []struct {
		name string
		// prepare makes vol's mapping fail.
		prepare func(t *testing.T) (vol string)
	}{
		{"another client has the lock", func(t *testing.T) string {
			f := newKrbdFixture(t)
			t.Cleanup(func() { _, _ = f.unstage(t) })
			return f.vol
		}},
		{"a dead client has the lock", func(t *testing.T) string {
			f := newKrbdFixture(t)
			leaveDeadOwner(t, f)
			t.Cleanup(func() { breakLocks(t, f.vol) })
			return f.vol
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			vol := c.prepare(t)
			n, _ := newPlugin(t)
			seenIn, lists := 0, 0
			for range rounds {
				req := stageReq(t, vol, newID("att"), 2, active, false)
				user := rbdconn.User(req.GetAttachmentId(), 1)
				var listed []int64
				stop, polled := make(chan struct{}), sync.WaitGroup{}
				polled.Go(func() {
					for {
						for _, s := range sessionsOf(t, user) {
							if !slices.Contains(listed, s.GID) {
								listed = append(listed, s.GID)
							}
						}
						lists++
						select {
						case <-stop:
							return
						default:
						}
					}
				})
				made := watchClients(t)
				start := time.Now()
				_, err := n.Stage(t.Context(), req)
				took := time.Since(start)
				close(stop)
				polled.Wait()
				gids := made()
				if err == nil {
					t.Fatal("the mapping did not fail")
				}
				if len(listed) > 0 {
					seenIn++
				}
				t.Logf("FACT a map that fails (%s): after %v: %v; clients made %v, listed by the monitors %v", c.name, took.Round(time.Millisecond), err, gids, listed)
				for _, gid := range listed {
					if !slices.Contains(gids, gid) {
						t.Errorf("the monitors listed client %d, which the kernel did not announce: %v", gid, gids)
					}
				}
				for _, gid := range gids {
					if left, _ := filepath.Glob(fmt.Sprintf("%s/*.client%d", cephDebugfs, gid)); len(left) > 0 {
						t.Errorf("client %d is left after the failed Map: %v", gid, left)
					}
				}
				start = time.Now()
				eventually(t, "the monitors list no session of "+user, func() bool { return len(sessionsOf(t, user)) == 0 })
				t.Logf("FACT the session of a failed map is gone %v after it", time.Since(start).Round(time.Millisecond))
			}
			t.Logf("FACT a map that fails (%s): its client was listed in %d of %d rounds (%d lists read)", c.name, seenIn, rounds, lists)
		})
	}
}
