// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"

	"github.com/ectobase/ectobase-provider-ceph/internal/cephtest"
	"github.com/ectobase/ectobase/pkg/ocidisk"
	"github.com/ectobase/ectobase/pkg/ocidisk/ocidisktest"
)

// pushLayer pushes layer, as is, as a disk of format ("raw" or "qcow2")
// with compression ("", "gzip" or "zstd") and the annotated virtual size.
func pushLayer(t testing.TB, tag, format, compression string, layer []byte, virtualSize int64) string {
	t.Helper()
	mediaType := ocidisktest.ArtifactType + "." + format
	if compression != "" {
		mediaType += "+" + compression
	}
	p, err := registry.Push(t.Context(), ocidisktest.Artifact{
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
	secret := ocidisktest.Pattern(disk, 51)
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
			return ocidisktest.QCOW2Backed(ctx, host, disk)
		}},
		{"the provider's keyring as the backing file", func(ctx context.Context) ([]byte, error) {
			return ocidisktest.QCOW2Backed(ctx, cfg.KeyringPath, disk)
		}},
		{"a json: backing file", func(ctx context.Context) ([]byte, error) {
			return ocidisktest.QCOW2Backed(ctx, `json:{"driver":"raw","file":{"driver":"file","filename":"`+host+`"}}`, disk)
		}},
		{"an nbd backing file", func(ctx context.Context) ([]byte, error) {
			return ocidisktest.QCOW2Backed(ctx, "nbd://"+ln.Addr().String()+"/disk", disk)
		}},
		{"a raw external data file", func(ctx context.Context) ([]byte, error) {
			return ocidisktest.QCOW2DataFile(ctx, host, disk, true)
		}},
		{"an external data file", func(ctx context.Context) ([]byte, error) {
			return ocidisktest.QCOW2DataFile(ctx, host, disk, false)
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
			expectFailed(t, info, eristatus.ReasonSourceInvalid, "qcow2")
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
	raw := ocidisktest.Pattern(1<<20, 52)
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

// expectRetrying checks that volume id's import ended with a transient
// failure: still PROVISIONING, the attempt's message naming want.
func expectRetrying(t testing.TB, rt *Runtime, id, want string) {
	t.Helper()
	rec := waitImportEnded(t, rt, id)
	if rec.Phase != phaseProvisioning || rec.Reason != "" || !strings.Contains(rec.Message, "the next CreateVolume retries it") || !strings.Contains(rec.Message, want) {
		t.Fatalf("the import ended %s, reason %q, message %q; want a transient failure naming %q", rec.Phase, rec.Reason, rec.Message, want)
	}
}

// TestImportFailureStages: what the source is to blame for FAILS the
// volume; what the provider's side is to blame for keeps it PROVISIONING,
// and the next CreateVolume retries it.
func TestImportFailureStages(t *testing.T) {
	raw := ocidisktest.Pattern(1<<20, 53)
	good, err := registry.PushDisk(t.Context(), "disks/stages", raw, "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	qcow2, err := ocidisktest.QCOW2(t.Context(), raw)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("a malformed qcow2 fails", func(t *testing.T) {
		rt := newRuntime(t)
		ref := pushLayer(t, "malformed", "qcow2", "", ocidisktest.Pattern(1<<20, 54), 1<<20)
		expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, ref), eristatus.ReasonSourceInvalid, "qemu-img info")
		expectNoScratch(t, rt)
	})
	t.Run("a truncated qcow2 fails", func(t *testing.T) {
		// Its header and tables are intact, so info passes, but its L2
		// entries point past its end: convert would read zeros.
		rt := newRuntime(t)
		ref := pushLayer(t, "truncated", "qcow2", "", qcow2[:len(qcow2)/2], 1<<20)
		expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, ref), eristatus.ReasonSourceInvalid, "qemu-img check")
		expectNoScratch(t, rt)
	})
	t.Run("a qcow2 of another size than annotated fails", func(t *testing.T) {
		rt := newRuntime(t)
		ref := pushLayer(t, "mismatch", "qcow2", "", qcow2, 2<<20)
		expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, ref), eristatus.ReasonSourceInvalid, "its annotation says 2097152")
		expectNoScratch(t, rt)
	})
	t.Run("an encrypted qcow2 fails", func(t *testing.T) {
		rt := newRuntime(t)
		enc, err := ocidisktest.QCOW2Encrypted(t.Context(), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		ref := pushLayer(t, "encrypted", "qcow2", "", enc, 1<<20)
		expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, ref), eristatus.ReasonSourceInvalid, "encrypted")
		expectNoScratch(t, rt)
	})
	t.Run("a qcow2 marked corrupt fails", func(t *testing.T) {
		rt := newRuntime(t)
		ref := pushLayer(t, "corrupt", "qcow2", "", ocidisktest.MarkCorrupt(qcow2), 1<<20)
		expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, ref), eristatus.ReasonSourceInvalid, "marked corrupt")
		expectNoScratch(t, rt)
	})
	for name, qemuImg := range map[string]string{
		"a missing qemu-img": filepath.Join(t.TempDir(), "no-qemu-img"),
		"a failing convert":  qemuImgWrapper(t, `[ "$1" = convert ] && { echo convert broke >&2; exit 1; }`),
	} {
		t.Run(name+" is retried", func(t *testing.T) {
			cfg := testConfig(t)
			cfg.QemuImg = qemuImg
			rt := newRuntimeWith(t, cfg)
			id := newVolumeID(t)
			req := createReq(id, 16<<20, ociSourceOf(good.Reference))
			if _, err := rt.CreateVolume(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			expectRetrying(t, rt, id, "qemu-img")
			expectNoScratch(t, rt)
			rt.Close()

			// The next CreateVolume, here with a working qemu-img, retries it.
			fixed := newRuntime(t)
			deleteLater(t, fixed, id)
			if info := settle(t, fixed, req); info.GetState() != ready {
				t.Fatalf("the retried import ended %v %q", info.GetState(), info.GetMessage())
			}
			if got := readImage(t, id, len(raw)); !bytes.Equal(got, raw) {
				t.Fatal("the retried import wrote other bytes")
			}
		})
	}
}

// TestQemuImgEnvironment: qemu-img gets PATH only, so CEPH_ARGS,
// CEPH_KEYRING and the like cannot redirect it (Decision 5).
func TestQemuImgEnvironment(t *testing.T) {
	t.Setenv("CEPH_ARGS", "--keyring=/nonexistent")
	t.Setenv("ECTOBASE_TEST_SENTINEL", "1")
	out := t.TempDir()
	cfg := testConfig(t)
	cfg.QemuImg = qemuImgWrapper(t, `tr '\0' '\n' < /proc/$$/environ > "`+out+`/env-$1"`)
	rt := newRuntimeWith(t, cfg)
	f, err := registry.PushDisk(t.Context(), "disks/env", ocidisktest.Pattern(1<<20, 55), "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	if info := importOutcome(t, rt, newVolumeID(t), 16<<20, f.Reference); info.GetState() != ready {
		t.Fatalf("the import ended %v %q", info.GetState(), info.GetMessage())
	}
	for _, step := range []string{"info", "convert"} {
		b, err := os.ReadFile(filepath.Join(out, "env-"+step))
		if err != nil {
			t.Fatalf("qemu-img %s did not run: %v", step, err)
		}
		if env := strings.Fields(string(b)); len(env) != 1 || env[0] != "PATH="+os.Getenv("PATH") {
			t.Fatalf("qemu-img %s ran with the environment %q, want PATH only", step, env)
		}
	}
}

// TestQCOW2ScratchIsBounded: a qcow2 layer padded far past what its volume
// can need (zeros compress to nothing) FAILS as too large instead of
// filling the state dir.
func TestQCOW2ScratchIsBounded(t *testing.T) {
	qcow2, err := ocidisktest.QCOW2(t.Context(), ocidisktest.Pattern(1<<20, 56))
	if err != nil {
		t.Fatal(err)
	}
	const size = 16 << 20
	padded := append(qcow2, make([]byte, ocidisk.MaxQCOW2(size)+1-int64(len(qcow2)))...)
	layer, err := ocidisktest.Compress(padded, "zstd")
	if err != nil {
		t.Fatal(err)
	}
	rt := newRuntime(t)
	ref := pushLayer(t, "padded", "qcow2", "zstd", layer, 1<<20)
	expectFailed(t, importOutcome(t, rt, newVolumeID(t), size, ref), eristatus.ReasonSourceTooLarge, "qcow2 layer")
	expectNoScratch(t, rt)

	// Exactly at the bound it imports.
	atBound := pushLayer(t, "at-bound", "qcow2", "zstd", mustCompress(t, padded[:len(padded)-1]), 1<<20)
	if info := importOutcome(t, rt, newVolumeID(t), size, atBound); info.GetState() != ready {
		t.Fatalf("a qcow2 layer at the bound ended %v %q", info.GetState(), info.GetMessage())
	}
}

func mustCompress(t testing.TB, b []byte) []byte {
	t.Helper()
	out, err := ocidisktest.Compress(b, "zstd")
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestDeleteVolumeDuringAQCOW2Convert: cancelling an import kills qemu-img,
// whose watch on the image would linger for osd_client_watch_timeout (30
// s). DeleteVolume still succeeds at once: an import is never IN_USE.
func TestDeleteVolumeDuringAQCOW2Convert(t *testing.T) {
	real, err := exec.LookPath("qemu-img")
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	// A slow convert: 64 KiB/s.
	cfg.QemuImg = qemuImgWrapper(t, `[ "$1" = convert ] && { shift; exec `+real+` convert -r 65536 "$@"; }`)
	rt := newRuntimeWith(t, cfg)
	f, err := registry.PushDisk(t.Context(), "disks/slow", ocidisktest.Pattern(4<<20, 57), "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	id := newVolumeID(t)
	if _, err := rt.CreateVolume(t.Context(), createReq(id, 16<<20, ociSourceOf(f.Reference))); err != nil {
		t.Fatal(err)
	}
	ioctx, err := rt.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	deadline := time.Now().Add(60 * time.Second)
	for {
		ws, err := rt.cluster.watchers(ioctx.IOContext)
		if err != nil {
			t.Fatal(err)
		}
		if len(ws) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("qemu-img convert never opened the image")
		}
		time.Sleep(50 * time.Millisecond)
	}
	start := time.Now()
	if _, err := rt.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}); err != nil {
		t.Fatalf("DeleteVolume during a qcow2 convert: %v", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("DeleteVolume during a qcow2 convert took %v", d)
	}
	if ok, err := rt.cluster.namespaceExists(id); err != nil || ok {
		t.Fatalf("namespace %s still exists after DeleteVolume (%v)", id, err)
	}
	expectNoScratch(t, rt)
}

// TestRestartedImportKeepsTheResolvedManifest: the first attempt records
// the digest the tag resolved to, so an attempt restarted after the tag
// moved still imports the disk the volume started with.
func TestRestartedImportKeepsTheResolvedManifest(t *testing.T) {
	first, second := ocidisktest.Pattern(1<<20, 58), ocidisktest.Pattern(1<<20, 59)
	push := func(disk []byte) ocidisktest.Pushed {
		p, err := registry.Push(t.Context(), ocidisktest.Artifact{
			Repository: "disks/retag", Tag: "v1", LayerMediaType: ocidisktest.ArtifactType + ".raw", Layer: disk, VirtualSize: 1 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a := push(first)
	id := newVolumeID(t)
	req := createReq(id, 16<<20, ociSourceOf(a.Reference))
	rt := newRuntime(t)
	holdBlobs(t)
	if _, err := rt.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	waitHeld(t)
	if got := readRecordOf(t, rt, id).Resolved; got != a.Descriptor.Digest.String() {
		t.Fatalf("the record pins %q, want the resolved manifest %s", got, a.Descriptor.Digest)
	}
	rt.Close() // the import is cancelled before it downloads the disk
	push(second)
	registry.ReleaseBlobs()

	restarted := newRuntime(t)
	deleteLater(t, restarted, id)
	if info := settle(t, restarted, req); info.GetState() != ready {
		t.Fatalf("the restarted import ended %v %q", info.GetState(), info.GetMessage())
	}
	if got := readImage(t, id, 1<<20); !bytes.Equal(got, first) {
		t.Fatal("the restarted import followed the moved tag")
	}
}

// TestStalledDownloadIsRetried: a registry that stops sending makes the
// attempt fail after the idle timeout, transiently, instead of leaving the
// volume PROVISIONING forever without progress.
func TestStalledDownloadIsRetried(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/stall", ocidisktest.Pattern(1<<20, 60), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.RegistryIdleTimeout = 500 * time.Millisecond
	rt := newRuntimeWith(t, cfg)
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	holdBlobs(t)
	req := createReq(id, 16<<20, ociSourceOf(f.Reference))
	if _, err := rt.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	expectRetrying(t, rt, id, "sent no data")
	registry.ReleaseBlobs()
	if info := settle(t, rt, req); info.GetState() != ready {
		t.Fatalf("the retried import ended %v %q", info.GetState(), info.GetMessage())
	}
}

// TestQemuImgActsAsItsOwnUser: qemu-img parses an untrusted image, so it
// never gets the provider's keyring: each import's convert runs as a user
// of its own, whose caps cover the volume's image only, with a keyring
// (0600) and a conf of its own; the user is gone after the import.
func TestQemuImgActsAsItsOwnUser(t *testing.T) {
	out := t.TempDir()
	cfg := testConfig(t)
	cfg.QemuImg = qemuImgWrapper(t, `[ "$1" = convert ] && for a; do case "$a" in driver=rbd,*)
	conf=$(echo "$a" | tr ',' '\n' | sed -n 's/^conf=//p')
	echo "$a" | tr ',' '\n' | sed -n 's/^user=//p' > "`+out+`/user"
	cp "$conf" "`+out+`/conf"
	keyring=$(sed -n 's/^keyring = //p' "$conf")
	cp "$keyring" "`+out+`/keyring"
	stat -c %a "$keyring" > "`+out+`/keyring-mode"
	stat -c %a "$(dirname "$keyring")" > "`+out+`/dir-mode"
esac; done`)
	rt := newRuntimeWith(t, cfg)
	f, err := registry.PushDisk(t.Context(), "disks/own-user", ocidisktest.Pattern(1<<20, 64), "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	id := newVolumeID(t)
	if info := importOutcome(t, rt, id, 16<<20, f.Reference); info.GetState() != ready {
		t.Fatalf("the import ended %v %q", info.GetState(), info.GetMessage())
	}
	read := func(name string) string {
		b, err := os.ReadFile(filepath.Join(out, name))
		if err != nil {
			t.Fatalf("qemu-img convert's %s: %v", name, err)
		}
		return strings.TrimSpace(string(b))
	}
	user, conf, keyring := read("user"), read("conf"), read("keyring")
	if user == cfg.User || user == "" {
		t.Fatalf("qemu-img ran as %q, the provider's user", user)
	}
	provider, err := os.ReadFile(cfg.KeyringPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(conf, cfg.KeyringPath) || strings.Contains(keyring, keyOf(provider)) {
		t.Fatal("qemu-img got the provider's keyring")
	}
	if !strings.Contains(keyring, "[client."+user+"]") {
		t.Fatalf("qemu-img's keyring is not its user's: %q", strings.SplitN(keyring, "\n", 2)[0])
	}
	if m := read("keyring-mode"); m != "600" {
		t.Fatalf("qemu-img's keyring has mode %s, want 600", m)
	}
	if m := read("dir-mode"); m != "700" {
		t.Fatalf("qemu-img's directory has mode %s, want 700", m)
	}
	if cephtest.Shared(t).UserExists(t, user) {
		t.Fatalf("the import's user %s outlived the import", user)
	}
	expectNoScratch(t, rt)
}

// keyOf is the key in a keyring.
func keyOf(keyring []byte) string {
	_, key, _ := strings.Cut(string(keyring), "key = ")
	key, _, _ = strings.Cut(key, "\n")
	return strings.TrimSpace(key)
}

// TestDeleteVolumeSparesAnotherProvider: two providers on one pool act as
// one cephx user. One's DeleteVolume of a volume the other is importing
// must not blocklist the other's connection (its own entity, but not its
// own import): it answers IN_USE, and the other keeps working.
func TestDeleteVolumeSparesAnotherProvider(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/two-providers", ocidisktest.Pattern(6<<20, 65), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	stalled, release := make(chan struct{}, 1), make(chan struct{})
	registry.Intercept(ocidisktest.StallBlobsAfter(5<<20, stalled, release))
	t.Cleanup(func() { registry.Intercept(nil) })
	t.Cleanup(func() { close(release) })

	importer, other := newRuntime(t), newRuntime(t)
	id := newVolumeID(t)
	deleteLater(t, importer, id)
	req := createReq(id, 16<<20, ociSourceOf(f.Reference))
	if _, err := importer.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	ioctx, err := other.cluster.ioctx(id)
	if err != nil {
		t.Fatal(err)
	}
	defer ioctx.Destroy()
	// The raw import writes through the importer's own connection: it
	// watches the image, and has written its first 4 MiB when the download
	// stalls.
	select {
	case <-stalled:
	case <-time.After(30 * time.Second):
		t.Fatal("the download never stalled")
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ws, err := other.cluster.watchers(ioctx.IOContext)
		if err != nil {
			t.Fatal(err)
		}
		if len(ws) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the import never opened the image")
		}
		time.Sleep(50 * time.Millisecond)
	}
	addr := importer.cluster.addr()
	_, err = other.DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
	expectReason(t, err, eristatus.ReasonInUse, "DeleteVolume of a volume another provider imports")
	if slices.Contains(blocklisted(t), addr) {
		t.Fatalf("the other provider's DeleteVolume blocklisted the importer's connection %s", addr)
	}
	registry.Intercept(nil)
	close(release)
	release = make(chan struct{})
	if info := settle(t, importer, req); info.GetState() != ready {
		t.Fatalf("the import ended %v %q", info.GetState(), info.GetMessage())
	}
	if importer.cluster.addr() != addr {
		t.Fatal("the importer had to reconnect")
	}
}

// retryConfig is a test config whose failed imports are retried at once
// and FAIL after attempts attempts.
func retryConfig(t testing.TB, attempts int) Config {
	cfg := testConfig(t)
	cfg.MaxImportAttempts = attempts
	cfg.ImportRetryBackoff = 50 * time.Millisecond
	return cfg
}

// TestImportOfARegistryThatNeverAnswers: a registry that accepts the
// connection and never answers must not hold the import forever: the
// resolution is bounded by RegistryIdleTimeout, the attempt fails, and the
// volume FAILS once MaxImportAttempts attempts did.
func TestImportOfARegistryThatNeverAnswers(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/hang", ocidisktest.Pattern(1<<20, 66), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	registry.Intercept(ocidisktest.HangManifests)
	t.Cleanup(func() { registry.Intercept(nil) })
	cfg := retryConfig(t, 2)
	cfg.RegistryIdleTimeout = 500 * time.Millisecond
	rt := newRuntimeWith(t, cfg)
	id := newVolumeID(t)
	info := importOutcome(t, rt, id, 16<<20, f.Reference)
	expectFailed(t, info, "", "2 attempts")
	if rec := readRecordOf(t, rt, id); rec.ImportAttempts != 2 {
		t.Fatalf("%d attempts, want 2", rec.ImportAttempts)
	}
}

// TestImportAttemptsAreBounded: a qcow2 that passes inspection but fails
// to convert (corrupt compressed clusters) is first taken for the
// provider's failure and retried, but its attempts count: after
// MaxImportAttempts the volume FAILS.
func TestImportAttemptsAreBounded(t *testing.T) {
	layer, err := ocidisktest.QCOW2BadCompressedData(t.Context(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	ref := pushLayer(t, "bad-compressed", "qcow2", "", layer, 1<<20)
	rt := newRuntimeWith(t, retryConfig(t, 3))
	id := newVolumeID(t)
	info := importOutcome(t, rt, id, 16<<20, ref)
	expectFailed(t, info, "", "qemu-img convert")
	if !strings.Contains(info.GetMessage(), "3 attempts") {
		t.Fatalf("the message %q does not count the attempts", info.GetMessage())
	}
	expectNoScratch(t, rt)
}

// TestImportAttemptDeadline: a download that never idles (a byte at a
// time) cannot hold an attempt beyond ImportTimeout.
func TestImportAttemptDeadline(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/trickle", ocidisktest.Pattern(1<<20, 67), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	registry.Intercept(ocidisktest.ThrottleBlobs(1, 10*time.Millisecond))
	t.Cleanup(func() { registry.Intercept(nil) })
	cfg := retryConfig(t, 1)
	cfg.ImportTimeout = time.Second
	rt := newRuntimeWith(t, cfg)
	expectFailed(t, importOutcome(t, rt, newVolumeID(t), 16<<20, f.Reference), "", "took longer than 1s")
}

// TestImportRetryBacksOff: after a failed attempt, a CreateVolume within
// the backoff starts none.
func TestImportRetryBacksOff(t *testing.T) {
	cfg := testConfig(t)
	cfg.QemuImg = qemuImgWrapper(t, `[ "$1" = convert ] && { echo convert broke >&2; exit 1; }`)
	cfg.ImportRetryBackoff = time.Hour
	rt := newRuntimeWith(t, cfg)
	f, err := registry.PushDisk(t.Context(), "disks/backoff", ocidisktest.Pattern(1<<20, 68), "qcow2", "")
	if err != nil {
		t.Fatal(err)
	}
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	req := createReq(id, 16<<20, ociSourceOf(f.Reference))
	if _, err := rt.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	expectRetrying(t, rt, id, "qemu-img")
	for range 3 {
		resp, err := rt.CreateVolume(t.Context(), req)
		if err != nil || resp.GetVolume().GetState() != provisioning {
			t.Fatalf("CreateVolume within the backoff = %v, %v", resp, err)
		}
	}
	if rec := waitImportEnded(t, rt, id); rec.ImportAttempts != 1 {
		t.Fatalf("CreateVolume within the backoff started attempt %d", rec.ImportAttempts)
	}
}

// TestImportsRunAtMostMaxConcurrent: imports beyond MaxConcurrentImports
// wait, their volumes PROVISIONING, without an attempt, until one ends.
func TestImportsRunAtMostMaxConcurrent(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/concurrent", ocidisktest.Pattern(1<<20, 70), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.MaxConcurrentImports = 1
	rt := newRuntimeWith(t, cfg)
	holdBlobs(t)
	first, second := newVolumeID(t), newVolumeID(t)
	reqs := map[string]*volumeruntimev1alpha1.CreateVolumeRequest{}
	for _, id := range []string{first, second} {
		deleteLater(t, rt, id)
		reqs[id] = createReq(id, 16<<20, ociSourceOf(f.Reference))
		if _, err := rt.CreateVolume(t.Context(), reqs[id]); err != nil {
			t.Fatal(err)
		}
		waitHeld(t)
	}
	time.Sleep(500 * time.Millisecond)
	if n := registry.HeldRequests(); n != 1 {
		t.Fatalf("%d downloads run, want 1", n)
	}
	if rec := readRecordOf(t, rt, second); rec.Phase != phaseProvisioning || rec.ImportAttempts != 0 {
		t.Fatalf("the queued import's volume is %s after %d attempts, want PROVISIONING without one", rec.Phase, rec.ImportAttempts)
	}
	registry.ReleaseBlobs()
	for id, req := range reqs {
		if info := settle(t, rt, req); info.GetState() != ready {
			t.Fatalf("volume %s's import ended %v %q", id, info.GetState(), info.GetMessage())
		}
	}
}

// TestImportRefusesAnOversizedLayer: the layer's descriptor names its
// size, and the download reads no more; but the descriptor comes from the
// tenant. A layer larger than any disk of the volume, with its metadata and
// compression, can be (zstd skippable frames, empty gzip members: bytes
// that decompress to nothing, which no idle timeout stops) is
// SOURCE_TOO_LARGE before it is downloaded.
func TestImportRefusesAnOversizedLayer(t *testing.T) {
	const size = 16 << 20
	ref := pushLayer(t, "skippable", "raw", "zstd", ocidisktest.ZstdSkippable(int(ocidisk.MaxLayer(size))+1), 1<<20)
	var blobs atomic.Int32
	registry.Intercept(func(w http.ResponseWriter, req *http.Request, next http.Handler) {
		if strings.Contains(req.URL.Path, "/blobs/") {
			blobs.Add(1)
		}
		next.ServeHTTP(w, req)
	})
	t.Cleanup(func() { registry.Intercept(nil) })
	rt := newRuntime(t)
	expectFailed(t, importOutcome(t, rt, newVolumeID(t), size, ref), eristatus.ReasonSourceTooLarge, "layer")
	if n := blobs.Load(); n != 0 {
		t.Fatalf("the import downloaded the oversized layer (%d blob requests)", n)
	}
}

// TestSlowDripImportIsRetried: a registry that sends a few bytes now and
// then never idles, and held an import slot for ImportTimeout (6 h) per
// attempt. Under ImportMinThroughput the attempt fails transiently, after
// the grace and a window.
func TestSlowDripImportIsRetried(t *testing.T) {
	f, err := registry.PushDisk(t.Context(), "disks/drip", ocidisktest.Pattern(1<<20, 68), "raw", "")
	if err != nil {
		t.Fatal(err)
	}
	registry.Intercept(ocidisktest.ThrottleBlobs(16, 20*time.Millisecond))
	t.Cleanup(func() { registry.Intercept(nil) })
	cfg := testConfig(t)
	cfg.ImportMinThroughput = 64 << 10
	cfg.ImportThroughputWindow, cfg.ImportThroughputGrace = 500*time.Millisecond, 500*time.Millisecond
	rt := newRuntimeWith(t, cfg)
	id := newVolumeID(t)
	deleteLater(t, rt, id)
	req := createReq(id, 16<<20, ociSourceOf(f.Reference))
	if _, err := rt.CreateVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	expectRetrying(t, rt, id, "too slowly")
	registry.Intercept(nil)
	if info := settle(t, rt, req); info.GetState() != ready {
		t.Fatalf("the retried import ended %v %q", info.GetState(), info.GetMessage())
	}
}
