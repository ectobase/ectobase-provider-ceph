// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"testing"

	"github.com/ceph/go-ceph/rbd"
)

// TestImageFeaturesAreKrbds: every feature of a volume's image is one
// krbd maps (spec §11): layering, exclusive-lock, object-map, fast-diff,
// deep-flatten, 0x3d as the kernel prints them; never journaling.
func TestImageFeaturesAreKrbds(t *testing.T) {
	if imageFeatures != 0x3d {
		t.Fatalf("imageFeatures = %#x, want 0x3d", uint64(imageFeatures))
	}
	if imageFeatures&rbd.FeatureJournaling != 0 {
		t.Fatal("journaling, which krbd cannot map")
	}
}
