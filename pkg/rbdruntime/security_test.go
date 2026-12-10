// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"syscall"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// The tests in this file act as a tenant: they hold an attachment's key,
// which a compromised host (or a guest that broke out of its
// qemu-storage-daemon) has, and attack the provider with it.

// tenant publishes a new attachment of volume id and returns a RADOS
// connection with its key.
func tenant(t *testing.T, rt *Runtime, id string) (att string, conn *rados.Conn) {
	t.Helper()
	att = newAttachmentID()
	resp, err := publish(t, rt, publishReq(att, id, 1, active))
	if err != nil {
		t.Fatal(err)
	}
	c, err := rbdconn.Parse(resp.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	conn, err = cephtest.Shared(t).ConnectAs(rbdconn.User(att), c.Key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	return att, conn
}

// tenantIOContext is an I/O context of conn on the pool in namespace ns.
func tenantIOContext(t *testing.T, conn *rados.Conn, ns string) *rados.IOContext {
	t.Helper()
	ioctx, err := conn.OpenIOContext(cephtest.Shared(t).Pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ioctx.Destroy)
	ioctx.SetNamespace(ns)
	return ioctx
}

func isEPERM(err error) bool { return errno(err) == int(syscall.EPERM) }

// TestTenantCannotReachTheRecord: the volume's record holds its epochs and
// fence watermark. A tenant who could rewrite it would evade Fence; one who
// could hold its lock would make Fence and DeleteVolume Unavailable for
// good. Its key can neither read, write nor lock the record.
func TestTenantCannotReachTheRecord(t *testing.T) {
	rt := newRuntime(t)
	id := newReadyVolume(t, rt)
	_, conn := tenant(t, rt, id)
	ns, oid := recordRef(id)
	ioctx := tenantIOContext(t, conn, ns)

	if _, err := ioctx.Read(oid, make([]byte, 4096), 0); !isEPERM(err) {
		t.Fatalf("the tenant's read of the record = %v, want EPERM", err)
	}
	if err := ioctx.WriteFull(oid, []byte(`{"version":1,"phase":"READY"}`)); !isEPERM(err) {
		t.Fatalf("the tenant's write of the record = %v, want EPERM", err)
	}
	ret, err := ioctx.LockExclusive(oid, lockName, "tenant", "tenant", time.Hour, nil)
	if !isEPERM(err) && ret != -int(syscall.EPERM) {
		t.Fatalf("the tenant's lock of the record = %d, %v; want EPERM", ret, err)
	}
	// The provider still fences the volume.
	if _, err := rt.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: id, UpToEpoch: 1}); err != nil {
		t.Fatalf("Fence after the tenant's attempts: %v", err)
	}
}
