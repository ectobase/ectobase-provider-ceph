// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"os"
	"testing"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumenodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumenode/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

const (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
)

func TestMain(m *testing.M) {
	// The stand-in agent of TestDaemonOutlivesItsAgent needs no cluster.
	if dir := os.Getenv(helperEnv); dir != "" {
		helperMain(dir)
		return
	}
	os.Exit(cephtest.Run(m))
}

func newID(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

func newNodeIn(t testing.TB, dir string) *Node {
	t.Helper()
	n, err := New(Options{StateDir: dir, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// connFor is the connection rbdruntime would publish for a user's key on
// volume vol of the test cluster.
func connFor(c *cephtest.Cluster, vol, key string) rbdconn.Connection {
	return rbdconn.Connection{Pool: c.Pool, Namespace: vol, Image: cephtest.Image, MonHost: c.MonHost, FSID: c.FSID, Key: key}
}

// newVolume creates a 16 MiB test volume holding data at its start.
func newVolume(t testing.TB, data []byte) string {
	t.Helper()
	c := cephtest.Shared(t)
	vol := newID("vol")
	c.NewVolume(t, vol, 16<<20)
	if data != nil {
		c.WriteImage(t, vol, data)
	}
	return vol
}

// stageReq is a Stage request for attachment att of vol at epoch in mode,
// with a fresh user for att.
func stageReq(t testing.TB, vol, att string, epoch int64, mode corev1alpha1.GrantMode) *volumenodev1alpha1.StageRequest {
	t.Helper()
	c := cephtest.Shared(t)
	key := c.NewUser(t, rbdconn.User(att), vol)
	return &volumenodev1alpha1.StageRequest{AttachmentId: att, VolumeId: vol, Epoch: epoch, Mode: mode, Connection: connFor(c, vol, key).Proto()}
}

// unstageLater unstages req's attachment when the test ends, before its
// user and volume are removed.
func unstageLater(t testing.TB, n *Node, req *volumenodev1alpha1.StageRequest) {
	t.Cleanup(func() {
		_, err := n.Unstage(context.Background(), &volumenodev1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch()})
		if err != nil {
			t.Errorf("unstaging %s: %v", req.GetAttachmentId(), err)
		}
	})
}

func (n *Node) daemonPID(att string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	if d := n.daemons[att]; d != nil {
		return d.pid
	}
	return 0
}

func (n *Node) pending(att string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.stagings[att]
	return s != nil && s.pending
}
