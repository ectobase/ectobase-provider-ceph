// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package identity_test

import (
	"context"
	"errors"
	"testing"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/identity"
	"github.com/ectobase/ectobase-provider-ceph/internal/version"
)

func TestServer(t *testing.T) {
	s := &identity.Server{
		Services:     []string{"svc.A"},
		Capabilities: map[string]string{identity.CapabilityVolumeDrivers: "ceph-rbd"},
	}
	info, err := s.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.GetProvider() != version.Provider || info.GetContractVersion() != "v1alpha1" || info.GetVersion() != version.Version {
		t.Fatalf("GetInfo = %v", info)
	}
	if len(info.GetServices()) != 1 || info.GetServices()[0] != "svc.A" || info.GetCapabilities()["eri.ectobase.dev/volume-drivers"] != "ceph-rbd" {
		t.Fatalf("GetInfo services/capabilities = %v / %v", info.GetServices(), info.GetCapabilities())
	}
	info.Capabilities["x"] = "y"
	if _, ok := s.Capabilities["x"]; ok {
		t.Fatal("GetInfo shares its capability map with the caller")
	}

	if p, _ := s.Probe(t.Context(), &identityv1alpha1.ProbeRequest{}); !p.GetReady() {
		t.Fatal("a server without a Ready check is not ready")
	}
	s.Ready = func(context.Context) error { return errors.New("down") }
	if p, err := s.Probe(t.Context(), &identityv1alpha1.ProbeRequest{}); err != nil || p.GetReady() {
		t.Fatalf("Probe with a failing check = %v, %v; want not ready and no error", p, err)
	}
}
