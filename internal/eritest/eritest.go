// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package eritest serves ERI servers over a real unix socket for tests, as
// the binaries do.
package eritest

import (
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/socket"
)

// Serve serves register's services on a unix socket in a short directory
// under /tmp (Decision 6) and returns a connection to it. Server and
// connection are closed when the test ends.
func Serve(t testing.TB, register func(*grpc.Server)) grpc.ClientConnInterface {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "eri-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	endpoint := "unix://" + filepath.Join(dir, "eri.sock")
	lis, err := socket.Listen(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := socket.Dial(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// Dialer returns a conformance.Dialer that always answers cc.
func Dialer(cc grpc.ClientConnInterface) conformance.Dialer {
	return func(*testing.T) grpc.ClientConnInterface { return cc }
}
