// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package ctlsock listens on the binaries' control sockets: the VolumePlugin
// and the in-process VolumeRuntime. Whoever can connect to one controls
// the provider's volumes, so they are their owner's alone.
package ctlsock

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/url"
	"os"
	"path/filepath"
)

// Listen listens on the unix socket of endpoint (unix:///abs/path) with
// mode 0600, whatever the process's umask: it binds the socket in a fresh
// 0700 directory next to the path, sets its mode, and renames it into
// place, so it is never reachable with a wider mode. A stale socket at the
// path is replaced.
func Listen(endpoint string) (net.Listener, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "unix" || u.Host != "" || !filepath.IsAbs(u.Path) {
		return nil, fmt.Errorf("endpoint %q: want unix:///abs/path", endpoint)
	}
	path := u.Path
	tmp, err := os.MkdirTemp(filepath.Dir(path), ".ctlsock-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	bound := filepath.Join(tmp, "s")
	lis, err := net.Listen("unix", bound)
	if err != nil {
		return nil, err
	}
	ul := lis.(*net.UnixListener)
	// The socket moves: closing the listener must not unlink another one.
	ul.SetUnlinkOnClose(false)
	if err := os.Chmod(bound, 0o600); err != nil {
		_ = lis.Close()
		return nil, err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		_ = lis.Close()
		return nil, fmt.Errorf("removing stale socket %s: %w", path, err)
	}
	if err := os.Rename(bound, path); err != nil {
		_ = lis.Close()
		return nil, err
	}
	return lis, nil
}
