// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"testing"
	"time"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// TestRevocationToleratesAMonitorDown: Fence, Unpublish and DeleteVolume
// read every monitor's sessions; they asked every monitor of the monmap,
// and failed while one was down. They ask the quorum: with one of three
// monitors killed, Fence (at once, while the dead monitor may still count
// as in quorum), Unpublish and DeleteVolume succeed, and the fenced
// writer is cut off.
func TestRevocationToleratesAMonitorDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	c, err := cephtest.StartWith(ctx, cephtest.Options{Mons: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	cfg := testConfig(t)
	cfg.ConfPath, cfg.KeyringPath, cfg.Pool = c.ConfPath, c.KeyringPath, c.Pool
	rt := newRuntimeWith(t, cfg)
	id := newReadyVolume(t, rt)
	att := attachmentOf(id, 11)
	resp, err := publishBound(rt, publishReq(id, 11, active))
	if err != nil {
		t.Fatal(err)
	}
	key, err := rbdconn.Parse(resp.GetConnection())
	if err != nil {
		t.Fatal(err)
	}
	conn, err := c.ConnectWith(string(key.Credential()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Shutdown)
	pio, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	imageID, err := imageID(pio.IOContext)
	pio.Destroy()
	if err != nil {
		t.Fatal(err)
	}
	w := &writer{ioctx: tenantIOContext(t, conn, id), oid: "rbd_data." + imageID + ".0000000000000000"}
	if err := w.write(); err != nil {
		t.Fatalf("the tenant's write before the fence: %v", err)
	}

	if err := c.StopMon("c"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := rt.Fence(t.Context(), fenceReq(id, 11, "Manual")); err != nil {
		t.Fatalf("Fence with mon.c down: %v (after %v)", err, time.Since(start))
	}
	t.Logf("Fence with mon.c down took %v", time.Since(start))
	w.expectCutOff(t, "Fence with mon.c down")
	if err := unpublish(rt, att, id); err != nil {
		t.Fatalf("Unpublish with mon.c down: %v", err)
	}
	if err := takeBack(rt, id); err != nil {
		t.Fatalf("the release of the base grant with mon.c down: %v", err)
	}
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatalf("DeleteVolume with mon.c down: %v", err)
	}
}
