// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package blockio_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/ectobase/ectobase-provider-ceph/internal/blockio"
)

func TestReadWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "disk")
	if err := os.WriteFile(path, make([]byte, 64<<10), 0o600); err != nil {
		t.Fatal(err)
	}
	d, err := blockio.Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	data := bytes.Repeat([]byte("ectobase"), blockio.Align/8*2)
	if _, err := d.WriteAt(data, blockio.Align); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(data))
	if _, err := d.ReadAt(got, blockio.Align); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read back: %v", err)
	}
	if _, err := d.ReadAt(make([]byte, 100), 0); err == nil {
		t.Fatal("an unaligned read was accepted")
	}
	ro, err := blockio.Open(path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ro.Close() }()
	if _, err := ro.WriteAt(data, 0); err == nil {
		t.Fatal("a read-only device took a write")
	}
}
