// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocitest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry/remote"

	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
)

func startRegistry(t *testing.T) *ocitest.Registry {
	t.Helper()
	r, err := ocitest.Start(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func fetchManifest(t *testing.T, r *ocitest.Registry, ref string) ocispec.Manifest {
	t.Helper()
	repo, err := remote.NewRepository(ref)
	if err != nil {
		t.Fatal(err)
	}
	repo.PlainHTTP = true
	desc, rc, err := repo.FetchReference(t.Context(), ref)
	if err != nil {
		t.Fatalf("fetching %s: %v", ref, err)
	}
	defer func() { _ = rc.Close() }()
	b, err := content.ReadAll(rc, desc)
	if err != nil {
		t.Fatal(err)
	}
	var m ocispec.Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestPushDiskVariants(t *testing.T) {
	r := startRegistry(t)
	raw := ocitest.Pattern(3<<20+512, 1)
	if len(raw) != 3<<20+512 {
		t.Fatalf("Pattern returned %d bytes", len(raw))
	}
	fixtures, err := r.PushAll(t.Context(), "disks/pattern", raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(fixtures) != 6 {
		t.Fatalf("PushAll pushed %d fixtures, want 6 (raw and qcow2, each plain, gzip and zstd)", len(fixtures))
	}
	seen := map[string]bool{}
	for _, f := range fixtures {
		seen[f.MediaType] = true
		m := fetchManifest(t, r, f.Reference)
		if m.ArtifactType != ocitest.ArtifactType {
			t.Errorf("%s: artifactType %q", f.Name, m.ArtifactType)
		}
		if m.Config.MediaType != ocispec.MediaTypeEmptyJSON {
			t.Errorf("%s: config media type %q, want the OCI empty descriptor", f.Name, m.Config.MediaType)
		}
		if len(m.Layers) != 1 || m.Layers[0].MediaType != f.MediaType {
			t.Errorf("%s: layers %+v, want one of %s", f.Name, m.Layers, f.MediaType)
		}
		if got := m.Annotations[ocitest.AnnotationVirtualSize]; got != "3146240" {
			t.Errorf("%s: virtual size annotation %q, want 3146240", f.Name, got)
		}
		if !bytes.Equal(f.Raw, raw) {
			t.Errorf("%s: fixture carries other raw bytes", f.Name)
		}
		if f.Digest == "" {
			t.Errorf("%s: no manifest digest", f.Name)
		}
	}
	for _, mt := range []string{
		"application/vnd.ectobase.disk.v1.raw", "application/vnd.ectobase.disk.v1.raw+gzip", "application/vnd.ectobase.disk.v1.raw+zstd",
		"application/vnd.ectobase.disk.v1.qcow2", "application/vnd.ectobase.disk.v1.qcow2+gzip", "application/vnd.ectobase.disk.v1.qcow2+zstd",
	} {
		if !seen[mt] {
			t.Errorf("no fixture of media type %s", mt)
		}
	}
}

func TestHoldBlobs(t *testing.T) {
	r := startRegistry(t)
	f, err := r.PushDisk(t.Context(), "disks/held", ocitest.Pattern(4096, 2), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	m := fetchManifest(t, r, f.Reference)
	repo, err := remote.NewRepository(f.Reference)
	if err != nil {
		t.Fatal(err)
	}
	repo.PlainHTTP = true

	r.HoldBlobs()
	done := make(chan error, 1)
	go func() {
		rc, err := repo.Fetch(context.Background(), m.Layers[0])
		if err == nil {
			_, err = io.Copy(io.Discard, rc)
			_ = rc.Close()
		}
		done <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for r.HeldRequests() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the blob request never reached the gate")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case err := <-done:
		t.Fatalf("a held blob download finished: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	r.ReleaseBlobs()
	if err := <-done; err != nil {
		t.Fatalf("the released download failed: %v", err)
	}
}
