// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/pkg/computelet"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
)

// alive waits until the chart's liveness probe succeeds. The kubelet gives a new
// container a minute, whatever Ceph does.
func (p *started) alive(t *testing.T) {
	t.Helper()
	p.within(t, 10*time.Second, "alive", func() bool { return p.probes("--live") })
}

// waits checks that the provider is alive and not ready for d.
func (p *started) waits(t *testing.T, d time.Duration) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(time.Second) {
		p.runs(t)
		if !p.probes("--live") {
			t.Fatal("not alive while Ceph is away")
		}
		if p.probes() {
			t.Fatal("ready while Ceph is away")
		}
	}
}

// refusesForNow checks that every call of the VolumeRuntime is answered at once, and so
// that core repeats it: nothing is marked failed, lost or done.
func (p *started) refusesForNow(t *testing.T) {
	t.Helper()
	conn, err := socket.Dial(p.endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	service := volumeruntimev1alpha1.VolumeRuntime_ServiceDesc
	if len(service.Methods) == 0 {
		t.Fatal("the VolumeRuntime has no calls")
	}
	for _, m := range service.Methods {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		err := conn.Invoke(ctx, "/"+service.ServiceName+"/"+m.MethodName, &emptypb.Empty{}, &emptypb.Empty{})
		cancel()
		if status.Code(err) != codes.Unavailable || eristatus.Reason(err) != "" {
			t.Errorf("%s while Ceph is away: %v; want Unavailable", m.MethodName, err)
		}
		if o := computelet.Classify(err); o != computelet.Transient || volumeprovider.FailureReason(err) != "" || volumeprovider.VolumeLost(err) {
			t.Errorf("%s while Ceph is away: core takes %v for %v, not for a call to repeat", m.MethodName, err, o)
		}
	}
}

// TestCephIsAwayAtTheStart: Ceph takes connections and never answers. It comes back after
// more than a minute, in which the kubelet would have restarted a provider that is not
// alive. The same process goes on, then and when Ceph is lost once more.
func TestCephIsAwayAtTheStart(t *testing.T) {
	c := cephtest.Shared(t)
	pause := func() {
		t.Helper()
		if err := c.Pause(); err != nil {
			t.Fatal(err)
		}
	}
	resume := func() {
		t.Helper()
		if err := c.Resume(); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = c.Resume() }) // for the tests after this one

	pause()
	p := startWithoutCentral(t, c, c.ConfPath, c.KeyringPath)
	p.alive(t)
	p.refusesForNow(t)
	p.waits(t, 65*time.Second)
	resume()
	back := time.Now()
	p.within(t, time.Minute, "ready", func() bool { return p.probes() })
	t.Logf("ready %v after Ceph came back", time.Since(back).Round(100*time.Millisecond))

	pause()
	p.within(t, 10*time.Second, "unready", func() bool { return !p.probes() })
	p.waits(t, 10*time.Second)
	resume()
	p.within(t, time.Minute, "ready again", func() bool { return p.probes() })
	p.ends(t)
}

// TestCephRefusesAtTheStart: nothing listens where the monitors should be, or they do not
// take the key. The provider goes on by itself once the files are right.
func TestCephRefusesAtTheStart(t *testing.T) {
	c := cephtest.Shared(t)
	conf, err := os.ReadFile(c.ConfPath)
	if err != nil {
		t.Fatal(err)
	}
	keyring, err := os.ReadFile(c.KeyringPath)
	if err != nil {
		t.Fatal(err)
	}
	for name, wrong := range map[string]struct{ conf, keyring string }{
		"no monitor":  {strings.ReplaceAll(string(conf), c.MonHost, "[v2:127.0.0.1:1]"), string(keyring)},
		"another key": {string(conf), "[client.admin]\n\tkey = AQDkMyFpAAAAABAAq0hZ3Jm8eF1w2c3d4e5f6g==\n"},
		"no keyring":  {string(conf), ""},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			put := func(conf, keyring string) (confPath, keyringPath string) {
				confPath, keyringPath = filepath.Join(dir, "ceph.conf"), filepath.Join(dir, "keyring")
				for path, content := range map[string]string{confPath: conf, keyringPath: keyring} {
					if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				return confPath, keyringPath
			}
			confPath, keyringPath := put(wrong.conf, wrong.keyring)
			p := startWithoutCentral(t, c, confPath, keyringPath)
			p.alive(t)
			p.refusesForNow(t)
			p.waits(t, 5*time.Second)
			put(string(conf), string(keyring))
			p.within(t, time.Minute, fmt.Sprintf("ready after %q", name), func() bool { return p.probes() })
			p.ends(t)
		})
	}
}
