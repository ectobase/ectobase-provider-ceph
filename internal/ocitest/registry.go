// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package ocitest runs an OCI registry for tests (CNCF distribution's
// `registry`, from the dev shell) and pushes ectobase disk artifacts (core's
// docs/oci-disk-artifact.md) to it with oras-go.
package ocitest

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/internal/testreap"
)

// Registry is a running registry, reached over plain HTTP at Host through a
// proxy that can hold blob downloads.
type Registry struct {
	// Host is the registry's host:port on 127.0.0.1.
	Host string

	cmd   *exec.Cmd
	dir   string
	proxy *httptest.Server
	// unwatch stops the watcher that stops the registry and removes dir
	// should the test process die without Close.
	unwatch func()

	mu      sync.Mutex
	held    bool
	release chan struct{}
	waiting atomic.Int32
	// blobs are the bodies served instead of the stored blobs, by digest.
	blobs map[string]servedBlob
	// intercept, when set, handles every request in place of the proxy.
	intercept Interceptor
}

// Interceptor handles a request to the registry in place of the proxy, e.g.
// to inject a fault; next is the proxy.
type Interceptor func(w http.ResponseWriter, req *http.Request, next http.Handler)

// Intercept makes f handle every request until Intercept(nil).
func (r *Registry) Intercept(f Interceptor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.intercept = f
}

// Start starts a registry. Close it.
func Start(ctx context.Context) (*Registry, error) {
	bin, err := exec.LookPath("registry")
	if err != nil {
		return nil, fmt.Errorf("ocitest: the distribution registry binary is required (nix develop): %w", err)
	}
	for _, d := range testreap.OrphanedDirs("ocitest") {
		_ = os.RemoveAll(d)
	}
	dir, err := os.MkdirTemp("", testreap.Prefix("ocitest")+"*")
	if err != nil {
		return nil, err
	}
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	config := fmt.Sprintf(`version: 0.1
log:
  level: error
storage:
  filesystem:
    rootdirectory: %s
  delete:
    enabled: true
http:
  addr: 127.0.0.1:%d
`, filepath.Join(dir, "data"), port)
	cfg := filepath.Join(dir, "config.yml")
	if err := os.WriteFile(cfg, []byte(config), 0o600); err != nil {
		return nil, err
	}
	logf, err := os.Create(filepath.Join(dir, "registry.log"))
	if err != nil {
		return nil, err
	}
	defer func() { _ = logf.Close() }()
	r := &Registry{dir: dir, cmd: exec.Command(bin, "serve", cfg)}
	r.cmd.Stdout, r.cmd.Stderr = logf, logf
	if err := r.cmd.Start(); err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("ocitest: starting the registry: %w", err)
	}
	// A test timeout panics, past every deferred Close.
	if r.unwatch, err = testreap.OnExit(fmt.Sprintf("kill %d; rm -rf %s", r.cmd.Process.Pid, testreap.Quote(dir))); err != nil {
		r.Close()
		return nil, err
	}
	upstream := &url.URL{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", port)}
	if err := waitUp(ctx, upstream.String()+"/v2/"); err != nil {
		r.Close()
		return nil, err
	}
	rp := httputil.NewSingleHostReverseProxy(upstream)
	proxy := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet && strings.Contains(req.URL.Path, "/blobs/") {
			r.gate(req.Context())
			if b, ok := r.override(req.URL.Path); ok {
				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("Content-Length", strconv.Itoa(b.length))
				_, _ = w.Write(b.body)
				return
			}
		}
		rp.ServeHTTP(w, req)
	})
	r.proxy = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		f := r.intercept
		r.mu.Unlock()
		if f != nil {
			f(w, req, proxy)
			return
		}
		proxy(w, req)
	}))
	r.Host = strings.TrimPrefix(r.proxy.URL, "http://")
	return r, nil
}

// Close stops the registry and removes its storage.
func (r *Registry) Close() {
	r.ReleaseBlobs()
	if r.proxy != nil {
		r.proxy.Close()
	}
	if r.cmd.Process != nil {
		_ = r.cmd.Process.Kill()
		_ = r.cmd.Wait()
	}
	_ = os.RemoveAll(r.dir)
	if r.unwatch != nil {
		r.unwatch()
	}
}

// HoldBlobs makes blob downloads wait until ReleaseBlobs.
func (r *Registry) HoldBlobs() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.held {
		r.held, r.release = true, make(chan struct{})
	}
}

// ReleaseBlobs lets held and later blob downloads proceed.
func (r *Registry) ReleaseBlobs() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.held {
		r.held = false
		close(r.release)
	}
}

// ServeBlob makes the registry answer every download of blob dgst (any
// repository) with body instead of the stored blob, e.g. wrong bytes under
// the right digest, with a Content-Length of length (len(body) if
// negative): a body shorter than that ends the response early. A nil body
// serves the stored blob again.
func (r *Registry) ServeBlob(dgst string, body []byte, length int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.blobs == nil {
		r.blobs = map[string]servedBlob{}
	}
	if body == nil {
		delete(r.blobs, dgst)
	} else {
		r.blobs[dgst] = servedBlob{body: body, length: length}
	}
}

type servedBlob struct {
	body   []byte
	length int
}

func (r *Registry) override(path string) (servedBlob, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for dgst, b := range r.blobs {
		if strings.HasSuffix(path, "/blobs/"+dgst) {
			if b.length < 0 {
				b.length = len(b.body)
			}
			return b, true
		}
	}
	return servedBlob{}, false
}

// HeldRequests is the number of blob downloads waiting at the gate.
func (r *Registry) HeldRequests() int { return int(r.waiting.Load()) }

func (r *Registry) gate(ctx context.Context) {
	r.mu.Lock()
	held, release := r.held, r.release
	r.mu.Unlock()
	if !held {
		return
	}
	r.waiting.Add(1)
	defer r.waiting.Add(-1)
	select {
	case <-release:
	case <-ctx.Done():
	}
}

func waitUp(ctx context.Context, u string) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("ocitest: the registry did not answer %s within 30s", u)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}
