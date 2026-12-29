// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package identity_test

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/identity"
	"github.com/ectobase/ectobase-provider-ceph/internal/version"
)

func TestServer(t *testing.T) {
	s := &identity.Server{
		Services: []string{"svc.A"},
		Capabilities: func() map[string]string {
			return map[string]string{identity.CapabilityVolumeDrivers: "ceph-rbd"}
		},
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
	if _, ok := s.Capabilities()["x"]; ok {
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

// A Ready check that hangs and ignores its context (librados' OSD Stat
// does): Probe answers not ready within ReadyTimeout, without an error.
func TestProbeOfAHungCheckIsNotReadyWithinTheDeadline(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	s := &identity.Server{
		ReadyTimeout: 100 * time.Millisecond,
		Ready: func(context.Context) error {
			<-release
			return nil
		},
	}
	start := time.Now()
	p, err := s.Probe(t.Context(), &identityv1alpha1.ProbeRequest{})
	if err != nil || p.GetReady() {
		t.Fatalf("Probe of a hung check = %v, %v; want not ready and no error", p, err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Probe of a hung check took %v; want about ReadyTimeout (100ms)", d)
	}
}

// Repeated probes of a hung check share one call: neither calls nor
// goroutines pile up. Once it returns, a new probe checks again.
func TestProbesOfAHungCheckShareOneCall(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	s := &identity.Server{
		ReadyTimeout: 20 * time.Millisecond,
		Ready: func(context.Context) error {
			calls.Add(1)
			<-release
			return nil
		},
	}
	probe := func() bool {
		p, err := s.Probe(t.Context(), &identityv1alpha1.ProbeRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return p.GetReady()
	}
	probe()
	before := runtime.NumGoroutine()
	for range 30 {
		if probe() {
			t.Fatal("a hung check answered ready")
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("31 probes of a hung check made %d calls; want 1", n)
	}
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Fatalf("goroutines grew from %d to %d over 30 probes of a hung check", before, after)
	}
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for !probe() {
		if time.Now().After(deadline) {
			t.Fatal("the check returned, but probes stay not ready")
		}
	}
	if !probe() {
		t.Fatal("a probe after the check returned is not ready")
	}
	if n := calls.Load(); n != 2 {
		t.Fatalf("calls after the check returned = %d; want 2", n)
	}
}
