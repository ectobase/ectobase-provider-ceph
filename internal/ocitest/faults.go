// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocitest

import (
	"context"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// isBlobGet reports whether req downloads a blob.
func isBlobGet(req *http.Request) bool {
	return req.Method == http.MethodGet && strings.Contains(req.URL.Path, "/blobs/")
}

// isManifest reports whether req asks for a manifest or a tag.
func isManifest(req *http.Request) bool { return strings.Contains(req.URL.Path, "/manifests/") }

// faultWriter passes a response on until n body bytes went through, then
// calls fault once, with the bytes written so far flushed. When fault
// returns false, the rest of the response is dropped.
type faultWriter struct {
	http.ResponseWriter
	n     int
	fault func(w http.ResponseWriter) bool
	done  bool
	drop  bool
}

func (f *faultWriter) Write(p []byte) (int, error) {
	if f.drop {
		return len(p), nil
	}
	if f.done {
		return f.ResponseWriter.Write(p)
	}
	if len(p) < f.n {
		f.n -= len(p)
		return f.ResponseWriter.Write(p)
	}
	if _, err := f.ResponseWriter.Write(p[:f.n]); err != nil {
		return 0, err
	}
	f.done = true
	if fl, ok := f.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
	if !f.fault(f.ResponseWriter) {
		f.drop = true
		return len(p), nil
	}
	n, err := f.ResponseWriter.Write(p[f.n:])
	return f.n + n, err
}

// StallBlobsAfter sends the first n bytes of every blob download, then
// signals stalled (without blocking) and waits until release is closed
// before it sends the rest: the download stalls mid-stream.
func StallBlobsAfter(n int, stalled chan<- struct{}, release <-chan struct{}) Interceptor {
	return func(w http.ResponseWriter, req *http.Request, next http.Handler) {
		if !isBlobGet(req) {
			next.ServeHTTP(w, req)
			return
		}
		next.ServeHTTP(&faultWriter{ResponseWriter: w, n: n, fault: func(http.ResponseWriter) bool {
			select {
			case stalled <- struct{}{}:
			default:
			}
			select {
			case <-release:
				return true
			case <-req.Context().Done():
				return false
			}
		}}, req)
	}
}

// CutBlobsAfter cuts the first times blob downloads off after n bytes of
// their bodies, under their full Content-Length: with reset, by resetting
// the connection (the client reads "connection reset by peer"), else by
// closing it (the client reads io.ErrUnexpectedEOF). Later downloads are
// served whole.
func CutBlobsAfter(n, times int, reset bool) Interceptor {
	var cut atomic.Int32
	return func(w http.ResponseWriter, req *http.Request, next http.Handler) {
		if !isBlobGet(req) || int(cut.Add(1)) > times {
			next.ServeHTTP(w, req)
			return
		}
		next.ServeHTTP(&faultWriter{ResponseWriter: w, n: n, fault: func(w http.ResponseWriter) bool {
			hj, ok := w.(http.Hijacker)
			if !ok {
				panic("ocitest: the response cannot be hijacked")
			}
			conn, buf, err := hj.Hijack()
			if err != nil {
				panic(err)
			}
			_ = buf.Flush()
			if tc, ok := conn.(*net.TCPConn); ok && reset {
				_ = tc.SetLinger(0)
			}
			_ = conn.Close()
			return false
		}}, req)
	}
}

// HangManifests answers no manifest request: each waits until the client
// gives up. Blobs are served.
func HangManifests(w http.ResponseWriter, req *http.Request, next http.Handler) {
	if !isManifest(req) {
		next.ServeHTTP(w, req)
		return
	}
	<-req.Context().Done()
}

// ThrottleBlobs sends every blob download in pieces of n bytes, one per
// tick: a download that never idles and takes as long as one likes.
func ThrottleBlobs(n int, tick time.Duration) Interceptor {
	return func(w http.ResponseWriter, req *http.Request, next http.Handler) {
		if !isBlobGet(req) {
			next.ServeHTTP(w, req)
			return
		}
		next.ServeHTTP(&throttledWriter{ResponseWriter: w, n: n, tick: tick, ctx: req.Context()}, req)
	}
}

type throttledWriter struct {
	http.ResponseWriter
	n    int
	tick time.Duration
	ctx  context.Context
}

func (t *throttledWriter) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		k := min(t.n, len(p))
		m, err := t.ResponseWriter.Write(p[:k])
		written += m
		if err != nil {
			return written, err
		}
		if fl, ok := t.ResponseWriter.(http.Flusher); ok {
			fl.Flush()
		}
		p = p[k:]
		select {
		case <-t.ctx.Done():
			return written, t.ctx.Err()
		case <-time.After(t.tick):
		}
	}
	return written, nil
}
