// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"testing"
)

// TestFlagReference writes the flags to the file that hack/docs-reference.sh names, as
// --help shows the usage without them.
func TestFlagReference(t *testing.T) {
	path := os.Getenv("ECTOBASE_FLAG_REFERENCE")
	if path == "" {
		t.Skip("only for hack/docs-reference.sh")
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	fs, _ := newFlagSet()
	fs.SetOutput(f)
	fs.PrintDefaults()
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}
