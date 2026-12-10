// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocidisk

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"testing"

	"github.com/klauspost/compress/zstd"
	"oras.land/oras-go/v2/content"
)

// TestDiskReaderDrainsBeforeVerifying: a decompressor may report its end
// before it has read the layer's last bytes (e.g. padding after the final
// frame). The reader drains the layer before it checks the digest, so a
// valid layer verifies.
func TestDiskReaderDrainsBeforeVerifying(t *testing.T) {
	layer := []byte("the disk, then bytes the decompressor never reads")
	disk := len("the disk")
	vr := content.NewVerifyReader(bytes.NewReader(layer), content.NewDescriptorFromBytes("", layer))
	d := &diskReader{r: io.LimitReader(vr, int64(disk)), vr: vr, body: io.NopCloser(nil), stop: func() {}}
	got, err := io.ReadAll(d)
	if err != nil || string(got) != "the disk" {
		t.Fatalf("read %q, %v; want the disk, verified", got, err)
	}
}

// failingBody yields b, then err.
type failingBody struct {
	b   []byte
	err error
}

func (f *failingBody) Read(p []byte) (int, error) {
	if len(f.b) == 0 {
		return 0, f.err
	}
	n := copy(p, f.b)
	f.b = f.b[n:]
	return n, nil
}

func (f *failingBody) Close() error { return nil }

// TestALostDownloadIsNotInvalid: a download that fails part-way (the
// connection reset, or the body cut short of its Content-Length) is
// ErrTransport, not ErrInvalid, whatever the decompressor makes of the
// error; a layer that does not decompress is ErrInvalid.
func TestALostDownloadIsNotInvalid(t *testing.T) {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(bytes.Repeat([]byte("the disk "), 1<<16))
	_ = w.Close()
	layer := buf.Bytes()
	enc, _ := zstd.NewWriter(nil)
	zlayer := enc.EncodeAll(bytes.Repeat([]byte("the disk "), 1<<16), nil)
	_ = enc.Close()
	reset := errors.New("connection reset by peer")
	for _, c := range []struct {
		name        string
		compression Compression
		body        []byte
		err         error
		invalid     bool
	}{
		{"raw, reset", CompressionNone, layer[:len(layer)/2], reset, false},
		{"gzip, reset", CompressionGzip, layer[:len(layer)/2], reset, false},
		{"gzip, reset before the header", CompressionGzip, nil, reset, false},
		{"zstd, reset", CompressionZstd, zlayer[:len(zlayer)/2], reset, false},
		{"gzip, not gzip", CompressionGzip, bytes.Repeat([]byte("x"), len(layer)), io.EOF, true},
		{"gzip, cut short", CompressionGzip, layer[:len(layer)/2], io.ErrUnexpectedEOF, false},
		{"raw, cut short", CompressionNone, layer[:len(layer)/2], io.ErrUnexpectedEOF, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			body := &failingBody{b: c.body, err: c.err}
			full := layer
			if c.compression == CompressionZstd {
				full = zlayer
			}
			rc, err := openLayer(t.Context(), body, content.NewDescriptorFromBytes("", full), c.compression, newWatchdog(0, rate{}, nil), func() {})
			if err == nil {
				_, err = io.ReadAll(rc)
				_ = rc.Close()
			}
			if err == nil || errors.Is(err, ErrInvalid) != c.invalid || errors.Is(err, ErrTransport) == c.invalid {
				t.Fatalf("read with error %v; want ErrInvalid %v, ErrTransport %v", err, c.invalid, !c.invalid)
			}
			if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
				t.Fatalf("read with error %v, which a reader can take for the end", err)
			}
		})
	}
}

func TestHostAllowed(t *testing.T) {
	allowed := []string{"registry.example.com", "cdn.example.com:443"}
	for host, want := range map[string]bool{
		"registry.example.com":      true,
		"Registry.Example.com:5000": true,
		"cdn.example.com:443":       true,
		"cdn.example.com":           false,
		"cdn.example.com:8443":      false,
		"evil.example.com":          false,
		"169.254.169.254":           false,
	} {
		if got := hostAllowed(allowed, host); got != want {
			t.Errorf("hostAllowed(%q) = %v, want %v", host, got, want)
		}
	}
	if !hostAllowed(nil, "anything:1") {
		t.Error("an empty allowlist refuses")
	}
}
