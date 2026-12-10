// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/identity"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdconn"
)

// identity is the Runtime's Identity (spec §3): the ceph-rbd driver, the
// oci-disk source, and a Probe that asks the monitors for health.
func (r *Runtime) identity() *identity.Server {
	return &identity.Server{
		Services: []string{volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName},
		Capabilities: map[string]string{
			identity.CapabilityVolumeDrivers: rbdconn.Driver,
			identity.CapabilityVolumeSources: identity.SourceOCIDisk,
		},
		Ready: func(ctx context.Context) error {
			_, end, ok := r.calls.enter(ctx)
			if !ok {
				return errClosed
			}
			defer end()
			_, err := r.cluster.mon(map[string]any{"prefix": "health", "format": "json"})
			return err
		},
	}
}
