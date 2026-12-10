// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocidisk

import (
	"bytes"
	"io"
	"testing"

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
