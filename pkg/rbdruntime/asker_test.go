// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"syscall"
	"testing"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

// TestTheAskingUserReachesNoData: its key can ask every OSD, and neither read nor write an
// object, in the pool of the volumes or by listing it.
func TestTheAskingUserReachesNoData(t *testing.T) {
	cl := cephtest.Shared(t)
	c := clusterTickets{newRuntime(t).cluster}
	prefix, err := c.askers()
	if err != nil {
		t.Fatal(err)
	}
	entity := prefix + "reaches-nothing"
	t.Cleanup(func() { _ = cl.RemoveUser(entity[len("client."):]) })
	made, err := c.makeAsker(entity)
	if err != nil {
		t.Fatal(err)
	}
	defer made.close()
	osds, err := c.osds()
	if err != nil {
		t.Fatal(err)
	}
	for _, osd := range osds {
		if _, err := made.connections(osd); err != nil {
			t.Errorf("OSD %d refuses its connections: %v", osd, err)
		}
		if _, err := made.discards(osd); err != nil {
			t.Errorf("OSD %d refuses its option: %v", osd, err)
		}
	}
	io, err := made.(radosAsker).conn.OpenIOContext(cl.Pool)
	if err != nil {
		t.Fatal(err)
	}
	defer io.Destroy()
	refused := func(what string, err error) {
		t.Helper()
		var e interface{ ErrorCode() int }
		if !errors.As(err, &e) || e.ErrorCode() != -int(syscall.EPERM) {
			t.Errorf("%s: %v, want EPERM", what, err)
		}
	}
	_, err = io.Stat("rbd_info")
	refused("stat", err)
	_, err = io.Read("rbd_info", make([]byte, 8), 0)
	refused("read", err)
	refused("write", io.WriteFull("the-asker-was-here", []byte("x")))
	refused("list", io.ListObjects(func(string) {}))
}
