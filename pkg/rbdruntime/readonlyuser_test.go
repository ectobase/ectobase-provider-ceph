// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"errors"
	"strings"
	"testing"

	"github.com/ceph/go-ceph/rados"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

// TestAReaderChangesNothing: with the key of a migration target before its
// Promote, or of a read-only attachment, nothing of the volume changes while the
// source writes, also for a client without librbd's manners: no object, and
// nothing through the classes' methods (the exclusive lock, a data object made by
// a copy-up, the image's or the directory's metadata).
func TestAReaderChangesNothing(t *testing.T) {
	for name, readOnly := range map[string]bool{"a target before its Promote": false, "a read-only target": true} {
		t.Run(name, func(t *testing.T) {
			rt := newRuntime(t)
			vol := newReadyVolume(t, rt)
			pub, err := publish(t, rt, publishReq(newAttachmentID(), vol, 1, active))
			if err != nil {
				t.Fatal(err)
			}
			src, err := openAs(t, string(pub.GetConnection().GetCredential()), vol)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = src.Close() })
			if err := tryWrite(src, 1); err != nil {
				t.Fatal(err)
			}
			req := publishReq(newAttachmentID(), vol, 2, target)
			req.ReadOnly = readOnly
			if pub, err = publish(t, rt, req); err != nil {
				t.Fatal(err)
			}
			user, key, _ := strings.Cut(string(pub.GetConnection().GetCredential()), ":")
			conn, err := cephtest.Shared(t).ConnectAs(user, key)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(conn.Shutdown)
			readerChangesNothing(t, rt, vol, tenantIOContext(t, conn, vol))
			if err := tryWrite(src, 2); err != nil {
				t.Fatalf("the source's write: %v", err)
			}
		})
	}
}

// readerChangesNothing tries each change of volume vol, whose writer holds the
// lock, through ioctx, a reader's.
func readerChangesNothing(t *testing.T, rt *Runtime, vol string, ioctx *rados.IOContext) {
	t.Helper()
	admin, err := rt.cluster.ioctx(vol)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Destroy()
	header, owners, err := imageLockers(admin.IOContext)
	if err != nil || len(owners) != 1 {
		t.Fatalf("the lock's owners: %+v, %v; want the writer", owners, err)
	}
	// It reads, so that what follows is not refused for another reason.
	if _, err := ioctx.ListLockers(header, imageLock); err != nil {
		t.Fatalf("the reader reads the lock: %v", err)
	}
	id := strings.TrimPrefix(header, "rbd_header.")
	data := "rbd_data." + id + ".0000000000000003"
	exec := func(oid, method string, in []byte) error {
		op := rados.CreateWriteOp()
		defer op.Release()
		op.Exec("rbd", method, in)
		return op.Operate(ioctx, oid, rados.OperationNoFlag)
	}
	for what, change := range map[string]func() error{
		"a write of a data object":   func() error { return ioctx.Write(data, []byte("x"), 0) },
		"a write of the header":      func() error { return ioctx.SetXattr(header, "x", []byte("x")) },
		"a copy-up of a data object": func() error { return exec(data, "copyup", []byte("the reader's")) },
		"a new size":                 func() error { return exec(header, "set_size", make([]byte, 8)) },
		"another image id":           func() error { return exec("rbd_id."+ImageName, "set_id", []byte("\x01\x00\x00\x00x")) },
		"an entry of the directory": func() error {
			return exec("rbd_directory", "dir_add_image", []byte("\x01\x00\x00\x00x\x01\x00\x00\x00y"))
		},
		"an object map":              func() error { return exec("rbd_object_map."+id, "object_map_save", nil) },
		"a lock beside the writer's": func() error { _, err := ioctx.LockExclusive(header, "another", "c", "", 0, nil); return err },
		"the end of the writer's lock": func() error {
			_, err := ioctx.BreakLock(header, imageLock, owners[0].locker, owners[0].cookie)
			return err
		},
	} {
		var code interface{ ErrorCode() int }
		if err := change(); !errors.As(err, &code) || code.ErrorCode() != -1 {
			t.Errorf("%s: %v, want EPERM", what, err)
		}
	}
	_, again, err := imageLockers(admin.IOContext)
	if err != nil || len(again) != 1 || again[0].locker != owners[0].locker {
		t.Errorf("the lock's owners are %+v, %v; were %+v", again, err, owners)
	}
	if st, err := admin.Stat(data); !errors.Is(err, rados.ErrNotFound) {
		t.Errorf("the data object is there: %+v, %v", st, err)
	}
}
