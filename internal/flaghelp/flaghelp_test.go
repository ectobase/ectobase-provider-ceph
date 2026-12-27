// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package flaghelp

import (
	"errors"
	"flag"
	"io"
	"testing"
)

func TestParse(t *testing.T) {
	fs := flag.NewFlagSet("x", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Int("hosts", 2, "How many hosts.")

	err := Parse(fs, []string{"--help"})
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("--help: %v, want flag.ErrHelp", err)
	}
	if want := "\nFlags:\n  -hosts int\n    \tHow many hosts. (default 2)"; err.Error() != want {
		t.Errorf("--help: %q, want %q", err, want)
	}
	if err := Parse(fs, []string{"--nope"}); err == nil || errors.Is(err, flag.ErrHelp) {
		t.Errorf("an unknown flag: %v", err)
	}
	if err := Parse(fs, []string{"--hosts=3"}); err != nil {
		t.Error(err)
	}
}
