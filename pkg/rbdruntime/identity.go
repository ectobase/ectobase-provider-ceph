// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/ectobase/ectobase/eri/capability"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/identity"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// identity is the Runtime's Identity (spec §3): the ceph-rbd driver, the
// oci-disk source, delegation, the writer handoff when advertised, and a Probe that
// does an OSD operation: a blocklisted connection is not ready (and is
// replaced), nor is a Runtime that is not connected yet.
func (r *Runtime) identity() *identity.Server {
	return &identity.Server{
		Services: []string{volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName},
		Capabilities: func() map[string]string {
			caps := map[string]string{
				identity.CapabilityVolumeDrivers: rbdconn.Driver,
				identity.CapabilityVolumeSources: identity.SourceOCIDisk,
				capability.Delegation:            "true",
			}
			// Experimental (Config.ExperimentalWriterHandoff). The cluster's versions decide
			// it, which nobody knows before the first connection. Core asks only an endpoint
			// that is ready.
			if r.calls.open() && r.writerHandoff {
				caps[capability.VolumeWriterHandoff] = "true"
			}
			return caps
		},
		Ready: func(ctx context.Context) error {
			_, end, err := r.calls.enter(ctx)
			if err != nil {
				return err
			}
			defer end()
			// An OSD operation, not a monitor command: a blocklisted
			// connection still talks to the monitors.
			err = r.cluster.probe()
			r.recoverFrom(err)
			return err
		},
	}
}

// QualifiedCephReleases are the Ceph releases ("major.minor") live migration was
// qualified on (Config.ExperimentalWriterHandoff).
var QualifiedCephReleases = []string{"20.2"}

// writerHandoffQualified reports whether every daemon of the cluster runs
// a qualified release (QualifiedCephReleases), and the versions it found.
func (c *cluster) writerHandoffQualified() (bool, []string, error) {
	out, err := c.mon(map[string]any{"prefix": "versions", "format": "json"})
	if err != nil {
		return false, nil, err
	}
	var v struct {
		Overall map[string]int `json:"overall"`
	}
	if err := json.Unmarshal(out, &v); err != nil {
		return false, nil, fmt.Errorf("decoding the cluster's versions: %w", err)
	}
	ok := len(v.Overall) > 0
	var seen []string
	for ver := range v.Overall {
		// "ceph version 20.2.4 (<sha>) tentacle (stable)"
		seen = append(seen, ver)
		f := strings.Fields(ver)
		if len(f) < 3 {
			ok = false
			continue
		}
		parts := strings.SplitN(f[2], ".", 3)
		if len(parts) < 2 || !slices.Contains(QualifiedCephReleases, parts[0]+"."+parts[1]) {
			ok = false
		}
	}
	slices.Sort(seen)
	return ok, seen, nil
}
