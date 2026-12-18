// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"strings"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase/eri/socket"

	"github.com/ectobase/ectobase-provider-ceph/internal/ctlsock"
	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

// serveRuntime serves rt on the unix socket endpoint, mode 0600, and
// returns a connection to it, and a function that closes both.
func serveRuntime(rt *rbdruntime.Runtime, endpoint string) (*grpc.ClientConn, func(), error) {
	if err := os.MkdirAll(filepath.Dir(strings.TrimPrefix(endpoint, "unix://")), 0o755); err != nil {
		return nil, nil, err
	}
	lis, err := ctlsock.Listen(endpoint)
	if err != nil {
		return nil, nil, err
	}
	srv := grpc.NewServer()
	rt.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	conn, err := socket.Dial(endpoint)
	if err != nil {
		srv.Stop()
		return nil, nil, err
	}
	return conn, func() {
		_ = conn.Close()
		srv.GracefulStop()
	}, nil
}
