// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package flaghelp has a program's --help list its flags, for programs whose
// flag sets print nothing by themselves.
package flaghelp

import (
	"errors"
	"flag"
	"strings"
)

// Parse parses args as fs.Parse does. For --help its error is flag.ErrHelp, and
// its text lists the flags of fs with their defaults.
func Parse(fs *flag.FlagSet, args []string) error {
	err := fs.Parse(args)
	if !errors.Is(err, flag.ErrHelp) {
		return err
	}
	var b strings.Builder
	fs.SetOutput(&b)
	fs.PrintDefaults()
	return help(b.String())
}

type help string

func (h help) Error() string { return "\nFlags:\n" + strings.TrimSuffix(string(h), "\n") }

func (help) Unwrap() error { return flag.ErrHelp }
