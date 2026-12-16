// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package probe is the binaries' probe command, the chart's exec probes:
// it calls the ERI Identity Probe on the binary's endpoint.
package probe

import (
	"context"
	"flag"
	"fmt"
	"io"
	"time"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
)

// Run runs the probe command with args ([--endpoint=unix:///...] [--live]
// [--timeout=5s]) and returns its exit status: 0 when the endpoint answers
// Probe ready (with --live: answers at all), 1 when it does not, 2 for bad
// flags. It writes why to out.
func Run(args []string, defaultEndpoint string, out io.Writer) int {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	fs.SetOutput(out)
	endpoint := fs.String("endpoint", defaultEndpoint, "The endpoint to probe: unix:///abs/path.")
	live := fs.Bool("live", false, "Succeed when the endpoint answers, ready or not (liveness).")
	timeout := fs.Duration("timeout", 5*time.Second, "How long the probe may take.")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	conn, err := socket.Dial(*endpoint)
	if err != nil {
		_, _ = fmt.Fprintf(out, "probe %s: %v\n", *endpoint, err)
		return 1
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	resp, err := identityv1alpha1.NewIdentityClient(conn).Probe(ctx, &identityv1alpha1.ProbeRequest{})
	switch {
	case err != nil:
		_, _ = fmt.Fprintf(out, "probe %s: %v\n", *endpoint, err)
		return 1
	case !resp.GetReady() && !*live:
		_, _ = fmt.Fprintf(out, "probe %s: not ready\n", *endpoint)
		return 1
	}
	return 0
}
