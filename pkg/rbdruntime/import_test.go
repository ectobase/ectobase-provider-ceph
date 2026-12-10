// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/ocitest"
)

// pushLayer pushes layer, as is, as a disk of format ("raw" or "qcow2")
// with compression ("", "gzip" or "zstd") and the annotated virtual size.
func pushLayer(t testing.TB, tag, format, compression string, layer []byte, virtualSize int64) string {
	t.Helper()
	mediaType := ocitest.ArtifactType + "." + format
	if compression != "" {
		mediaType += "+" + compression
	}
	p, err := registry.Push(t.Context(), ocitest.Artifact{
		Repository: "disks/import", Tag: tag, LayerMediaType: mediaType, Layer: layer, VirtualSize: virtualSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p.Reference
}

// importOutcome creates volume id of size bytes from reference with rt and
// waits for the import to end.
func importOutcome(t testing.TB, rt *Runtime, id string, size int64, reference string) *volumeruntimev1alpha1.VolumeInfo {
	t.Helper()
	deleteLater(t, rt, id)
	return settle(t, rt, createReq(id, size, ociSourceOf(reference)))
}

// expectFailed checks that info is FAILED with reason and a message
// containing want.
func expectFailed(t testing.TB, info *volumeruntimev1alpha1.VolumeInfo, reason, want string) {
	t.Helper()
	if info.GetState() != failed || info.GetReason() != reason || !strings.Contains(info.GetMessage(), want) {
		t.Fatalf("the import ended %v, reason %q, message %q; want FAILED, reason %q, a message containing %q",
			info.GetState(), info.GetReason(), info.GetMessage(), reason, want)
	}
}

// expectNoScratch checks that the state dir holds no import scratch file.
func expectNoScratch(t testing.TB, rt *Runtime) {
	t.Helper()
	left, err := filepath.Glob(filepath.Join(rt.cfg.StateDir, "import-*"))
	if err != nil || len(left) > 0 {
		t.Fatalf("scratch files left in the state dir: %v (%v)", left, err)
	}
}

// TestQCOW2ImportRefusesExternalFiles: a qcow2 layer naming a backing file
// or an external data file would make qemu-img copy a host file, another
// volume or a network resource into the tenant's volume. Such a disk FAILS,
// and the volume never holds the file's bytes.
func TestQCOW2ImportRefusesExternalFiles(t *testing.T) {
	const disk = 1 << 20
	secret := ocitest.Pattern(disk, 51)
	host := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(host, secret, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	keyring, err := os.ReadFile(cfg.KeyringPath)
	if err != nil {
		t.Fatal(err)
	}
	keyLine := keyring[bytes.Index(keyring, []byte("key = ")):]
	keyLine = keyLine[:bytes.IndexByte(keyLine, '\n')]

	// An nbd backing file must not even be connected to.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	var dialed atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			dialed.Add(1)
			_ = c.Close()
		}
	}()

	cases := []struct {
		name  string
		layer func(ctx context.Context) ([]byte, error)
	}{
		{"a host file as the backing file", func(ctx context.Context) ([]byte, error) {
			return ocitest.QCOW2Backed(ctx, host, disk)
		}},
		{"the provider's keyring as the backing file", func(ctx context.Context) ([]byte, error) {
			return ocitest.QCOW2Backed(ctx, cfg.KeyringPath, disk)
		}},
		{"a json: backing file", func(ctx context.Context) ([]byte, error) {
			return ocitest.QCOW2Backed(ctx, `json:{"driver":"raw","file":{"driver":"file","filename":"`+host+`"}}`, disk)
		}},
		{"an nbd backing file", func(ctx context.Context) ([]byte, error) {
			return ocitest.QCOW2Backed(ctx, "nbd://"+ln.Addr().String()+"/disk", disk)
		}},
		{"a raw external data file", func(ctx context.Context) ([]byte, error) {
			return ocitest.QCOW2DataFile(ctx, host, disk, true)
		}},
		{"an external data file", func(ctx context.Context) ([]byte, error) {
			return ocitest.QCOW2DataFile(ctx, host, disk, false)
		}},
	}
	rt := newRuntimeWith(t, cfg)
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			layer, err := c.layer(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			ref := pushLayer(t, "external-"+string(rune('a'+i)), "qcow2", "", layer, disk)
			id := newVolumeID(t)
			info := importOutcome(t, rt, id, 16<<20, ref)
			expectFailed(t, info, "", "qcow2")
			img := readImage(t, id, 16<<20)
			if bytes.Contains(img, secret[:4096]) {
				t.Fatal("the volume holds the host file's bytes")
			}
			if bytes.Contains(img, keyLine) {
				t.Fatal("the volume holds the provider's keyring")
			}
			expectNoScratch(t, rt)
		})
	}
	if n := dialed.Load(); n > 0 {
		t.Fatalf("the import connected to the nbd backing file %d times", n)
	}
}

// qemuImgWrapper returns a qemu-img that runs script (sh, with the
// arguments in "$@") and then the real qemu-img.
func qemuImgWrapper(t testing.TB, script string) string {
	t.Helper()
	real, err := exec.LookPath("qemu-img")
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "qemu-img")
	body := "#!/bin/sh\n" + script + "\nexec " + real + ` "$@"` + "\n"
	if err := os.WriteFile(p, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestQemuImgRunsUnderLimits: qemu-img parses an untrusted image, so it
// runs with CPU-time and address-space limits and no core dumps.
func TestQemuImgRunsUnderLimits(t *testing.T) {
	out := t.TempDir()
	cfg := testConfig(t)
	cfg.QemuImg = qemuImgWrapper(t, `{ ulimit -t; ulimit -v; ulimit -c; } > "`+out+`/limits-$1"`)
	rt := newRuntimeWith(t, cfg)
	raw := ocitest.Pattern(1<<20, 52)
	f, err := registry.PushDisk(t.Context(), "disks/limits", raw, "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	if info := importOutcome(t, rt, newVolumeID(t), 16<<20, f.Reference); info.GetState() != ready {
		t.Fatalf("the import ended %v %q", info.GetState(), info.GetMessage())
	}
	for _, step := range []string{"info", "convert"} {
		b, err := os.ReadFile(filepath.Join(out, "limits-"+step))
		if err != nil {
			t.Fatalf("qemu-img %s did not run: %v", step, err)
		}
		lines := strings.Fields(string(b))
		if len(lines) != 3 || lines[0] == "unlimited" || lines[1] == "unlimited" || lines[2] != "0" {
			t.Fatalf("qemu-img %s ran with limits cpu %v, as, core (KiB): %q", step, lines, b)
		}
	}
}

// waitImportEnded waits until volume id's import no longer runs, and
// returns its record.
func waitImportEnded(t testing.TB, rt *Runtime, id string) *record {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for rt.imports.active(id) {
		if time.Now().After(deadline) {
			t.Fatalf("volume %s's import still runs after 90s", id)
		}
		time.Sleep(50 * time.Millisecond)
	}
	return readRecordOf(t, rt, id)
}

func readRecordOf(t testing.TB, rt *Runtime, id string) *record {
	t.Helper()
	var rec *record
	if err := rt.store.withLock(t.Context(), id, func(l *locked) error { rec = l.rec; return nil }); err != nil {
		t.Fatal(err)
	}
	return rec
}
