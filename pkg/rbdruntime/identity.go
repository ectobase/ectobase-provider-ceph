// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"

	"github.com/ectobase/ectobase/eri/capability"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/identity"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// identity is the Runtime's Identity (spec §3): the ceph-rbd driver, the
// oci-disk source, the writer handoff when advertised, and a Probe that
// does an OSD operation: a blocklisted connection is not ready (and is
// replaced).
func (r *Runtime) identity() *identity.Server {
	caps := map[string]string{
		identity.CapabilityVolumeDrivers: rbdconn.Driver,
		identity.CapabilityVolumeSources: identity.SourceOCIDisk,
	}
	if r.writerHandoff {
		// Experimental (Config.ExperimentalWriterHandoff; handoff.go).
		caps[capability.VolumeWriterHandoff] = "true"
	}
	if r.cfg.EnableDelegation {
		caps[capability.Delegation] = "true"
	}
	return &identity.Server{
		Services:     []string{volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName},
		Capabilities: caps,
		Ready: func(ctx context.Context) error {
			_, end, ok := r.calls.enter(ctx)
			if !ok {
				return errClosed
			}
			defer end()
			// An OSD operation, not a monitor command: a blocklisted
			// connection still talks to the monitors.
			err := r.cluster.probe()
			r.recoverFrom(err)
			return err
		},
	}
}
