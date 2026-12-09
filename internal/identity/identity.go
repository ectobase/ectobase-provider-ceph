// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package identity is the ERI Identity service both of the provider's
// endpoints serve.
package identity

import (
	"context"
	"maps"
	"slices"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/version"
)

const (
	// ContractVersion is the ERI contract version the provider implements.
	ContractVersion = "v1alpha1"
	// CapabilityVolumeDrivers lists the connection drivers an endpoint
	// publishes or consumes (identity.proto).
	CapabilityVolumeDrivers = "eri.ectobase.dev/volume-drivers"
	// CapabilityVolumeSources lists the volume sources a VolumeRuntime
	// imports (identity.proto).
	CapabilityVolumeSources = "eri.ectobase.dev/volume-sources"
	// SourceOCIDisk is the OCI disk artifact source.
	SourceOCIDisk = "oci-disk"
)

// Server is an Identity server.
type Server struct {
	identityv1alpha1.UnimplementedIdentityServer

	// Services are the fully-qualified ERI services of the endpoint.
	Services []string
	// Capabilities are reported by GetInfo.
	Capabilities map[string]string
	// Ready, when set, decides Probe: an error means not ready.
	Ready func(ctx context.Context) error
}

func (s *Server) GetInfo(context.Context, *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	return &identityv1alpha1.GetInfoResponse{
		Provider:        version.Provider,
		Version:         version.Version,
		Services:        slices.Clone(s.Services),
		Capabilities:    maps.Clone(s.Capabilities),
		ContractVersion: ContractVersion,
	}, nil
}

func (s *Server) Probe(ctx context.Context, _ *identityv1alpha1.ProbeRequest) (*identityv1alpha1.ProbeResponse, error) {
	if s.Ready != nil && s.Ready(ctx) != nil {
		return &identityv1alpha1.ProbeResponse{Ready: false}, nil
	}
	return &identityv1alpha1.ProbeResponse{Ready: true}, nil
}
