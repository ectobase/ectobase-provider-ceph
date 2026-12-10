// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package qsdnode

import (
	"sync"
	"testing"

	"github.com/ectobase/ectobase/eri/conformance"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase-provider-ceph/internal/eritest"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// TestConformance runs core's ERI VolumeNode suite against the real server
// staging real RBD volumes (spec §6). NewConnection makes each volume once,
// in the row that first names it, and a cephx user per attachment, as
// rbdruntime's Publish would; both are removed when the row ends, after the
// row's Unstage.
func TestConformance(t *testing.T) {
	c := cephtest.Shared(t)
	n := newNodeIn(t, shortDir(t))
	var made sync.Map
	conformance.VolumeNode(t, conformance.VolumeNodeFixture{
		Dial: eritest.Dialer(eritest.Serve(t, n.Register)),
		NewConnection: func(t *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection {
			if _, loaded := made.LoadOrStore(volumeID, true); !loaded {
				c.NewVolume(t, volumeID, 16<<20)
			}
			key := c.NewUser(t, rbdconn.User(attachmentID), volumeID)
			return connFor(c, volumeID, key).Proto()
		},
	})
}
