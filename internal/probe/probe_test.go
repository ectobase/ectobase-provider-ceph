// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package probe_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/ctlsock"
	"github.com/ectobase/ectobase-provider-ceph/internal/identity"
	"github.com/ectobase/ectobase-provider-ceph/internal/probe"
)

// serve serves an Identity whose Probe answers ready, and returns its
// endpoint.
func serve(t *testing.T, ready bool) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "probe") // unix socket paths are short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	endpoint := "unix://" + filepath.Join(dir, "s.sock")
	lis, err := ctlsock.Listen(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	identityv1alpha1.RegisterIdentityServer(srv, &identity.Server{Ready: func(context.Context) error {
		if ready {
			return nil
		}
		return errors.New("not ready")
	}})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return endpoint
}

func run(args ...string) (int, string) {
	var out bytes.Buffer
	code := probe.Run(args, "unix:///nonexistent/default.sock", &out)
	return code, out.String()
}

func TestReady(t *testing.T) {
	if code, out := run("--endpoint=" + serve(t, true)); code != 0 {
		t.Fatalf("probe of a ready endpoint: %d, %s", code, out)
	}
}

func TestNotReady(t *testing.T) {
	code, out := run("--endpoint=" + serve(t, false))
	if code == 0 || !strings.Contains(out, "not ready") {
		t.Fatalf("probe of an endpoint that is not ready: %d, %q", code, out)
	}
}

// --live asks only that the endpoint answers: liveness, which a Ceph
// cluster out of reach must not fail.
func TestLiveAnswersWhenNotReady(t *testing.T) {
	if code, out := run("--live", "--endpoint="+serve(t, false)); code != 0 {
		t.Fatalf("probe --live of an endpoint that answers: %d, %s", code, out)
	}
}

func TestNoEndpoint(t *testing.T) {
	for _, args := range [][]string{{}, {"--live"}} {
		if code, _ := run(append(args, "--timeout=1s")...); code == 0 {
			t.Fatalf("probe %v of a missing socket succeeded", args)
		}
	}
}

func TestBadFlag(t *testing.T) {
	if code, _ := run("--nope"); code != 2 {
		t.Fatalf("probe --nope: %d, want 2", code)
	}
}
