// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package identity is the ERI Identity service both of the provider's
// endpoints serve.
package identity

import (
	"context"
	"crypto/rand"
	"slices"
	"sync"
	"time"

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

// instanceID is this process's: every endpoint it serves reports the same,
// and a restarted one another, so that a caller knows to ask GetInfo again.
var instanceID = rand.Text()

// Server is an Identity server.
type Server struct {
	identityv1alpha1.UnimplementedIdentityServer

	// Services are the fully-qualified ERI services of the endpoint.
	Services []string
	// Capabilities, when set, are reported by GetInfo. It never reaches the backend.
	Capabilities func() map[string]string
	// Ready, when set, decides Probe: an error means not ready. It may
	// ignore its context (librados' OSD operations do): one call runs at a
	// time, and the probes that come while it runs wait for that call.
	Ready func(ctx context.Context) error
	// ReadyTimeout is how long Probe waits for Ready before it answers
	// not ready (DefaultReadyTimeout when 0). It is below the probe
	// client's timeout, so a slow backend makes the endpoint not ready
	// instead of making the probe time out.
	ReadyTimeout time.Duration

	mu       sync.Mutex
	inflight *readyCall
}

// DefaultReadyTimeout is Server.ReadyTimeout's default.
const DefaultReadyTimeout = 2 * time.Second

// readyCall is a running Ready check: done is closed once err is set.
type readyCall struct {
	done chan struct{}
	err  error
}

func (s *Server) GetInfo(context.Context, *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	var capabilities map[string]string
	if s.Capabilities != nil {
		capabilities = s.Capabilities()
	}
	return &identityv1alpha1.GetInfoResponse{
		Provider:        version.Provider,
		Version:         version.Version,
		Services:        slices.Clone(s.Services),
		Capabilities:    capabilities,
		ContractVersion: ContractVersion,
		InstanceId:      instanceID,
	}, nil
}

// Probe answers whether Ready passes within ReadyTimeout. A liveness
// check uses GetInfo, which never calls Ready.
func (s *Server) Probe(ctx context.Context, _ *identityv1alpha1.ProbeRequest) (*identityv1alpha1.ProbeResponse, error) {
	if s.Ready == nil {
		return &identityv1alpha1.ProbeResponse{Ready: true, InstanceId: instanceID}, nil
	}
	timeout := s.ReadyTimeout
	if timeout <= 0 {
		timeout = DefaultReadyTimeout
	}
	call := s.check(timeout)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-call.done:
		return &identityv1alpha1.ProbeResponse{Ready: call.err == nil, InstanceId: instanceID}, nil
	case <-timer.C:
	case <-ctx.Done():
	}
	return &identityv1alpha1.ProbeResponse{Ready: false, InstanceId: instanceID}, nil
}

// check returns the running Ready check, or starts one. The check has a
// context of its own, since it can outlive the probe that started it.
func (s *Server) check(timeout time.Duration) *readyCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inflight != nil {
		return s.inflight
	}
	call := &readyCall{done: make(chan struct{})}
	s.inflight = call
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		call.err = s.Ready(ctx)
		s.mu.Lock()
		s.inflight = nil
		s.mu.Unlock()
		close(call.done)
	}()
	return call
}
