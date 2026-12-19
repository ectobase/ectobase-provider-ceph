// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/pkg/rbdruntime"
)

const fenceUsage = `usage: ectobase-ceph-volumeprovider fence list    --ceph-keyring=PATH --ceph-pool=POOL [--ceph-conf=PATH] [--ceph-user=NAME]
       ectobase-ceph-volumeprovider fence audit   (the same flags)
       ectobase-ceph-volumeprovider fence release (the same flags) --volume=ID [--holder=HOLDER]... --evidence=EVIDENCE --note=TEXT

A fence obligation keeps a fenced client's OSD blocklist entry for good: a
krbd client writes again once its entry is gone. list shows them; audit
checks every entry and reinstalls a missing one (a data-integrity incident);
release removes the obligations of a volume (or of its --holder ones) on the
evidence you verified, and every entry no other obligation needs.
EVIDENCE: unmapped (the attachment's device was unmapped and nothing of it
is outstanding), rebooted (its host rebooted), physically-fenced (its host
was fenced at the power or network and restarts under control). A deleted
user or Host, an expired Lease, elapsed time or a Ready Host are not
evidence.`

// fenceCommand is a parsed fence subcommand.
type fenceCommand struct {
	verb    string
	ceph    rbdruntime.Config
	release rbdruntime.FenceRelease
	timeout time.Duration
}

func parseFenceFlags(args []string) (*fenceCommand, error) {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		return nil, flag.ErrHelp
	}
	c := &fenceCommand{verb: args[0]}
	if c.verb != "list" && c.verb != "audit" && c.verb != "release" {
		return nil, fmt.Errorf("fence %s: want list, audit or release", c.verb)
	}
	fs := flag.NewFlagSet("fence "+c.verb, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&c.ceph.ConfPath, "ceph-conf", "/etc/ceph/ceph.conf", "ceph.conf of the cluster.")
	fs.StringVar(&c.ceph.KeyringPath, "ceph-keyring", "", "Keyring of --ceph-user (required).")
	fs.StringVar(&c.ceph.User, "ceph-user", "admin", "cephx user, without \"client.\": the provider's.")
	fs.StringVar(&c.ceph.Pool, "ceph-pool", "", "RADOS pool of the VolumePool (required).")
	fs.DurationVar(&c.timeout, "timeout", 2*time.Minute, "How long the command may take.")
	var evidence string
	if c.verb == "release" {
		fs.StringVar(&c.release.Volume, "volume", "", "Volume whose obligations are released (required).")
		fs.Func("holder", "An obligation's holder (attachment/ID, client/GID, host/IP); repeatable. None: every obligation of the volume.", func(v string) error {
			c.release.Holders = append(c.release.Holders, v)
			return nil
		})
		fs.StringVar(&evidence, "evidence", "", "What you verified: unmapped, rebooted or physically-fenced (required).")
		fs.StringVar(&c.release.Note, "note", "", "What was verified, how, and by whom (required; recorded).")
	}
	if err := fs.Parse(args[1:]); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("fence %s: unexpected arguments %v", c.verb, fs.Args())
	}
	if c.ceph.KeyringPath == "" || c.ceph.Pool == "" {
		return nil, errors.New("--ceph-keyring and --ceph-pool are required")
	}
	if c.verb == "release" {
		c.release.Evidence = rbdruntime.Evidence(evidence)
		if c.release.Volume == "" || evidence == "" || strings.TrimSpace(c.release.Note) == "" {
			return nil, errors.New("fence release: --volume, --evidence and --note are required")
		}
	}
	return c, nil
}

// runFence runs a fence subcommand, printing to out, and returns the exit
// status.
func runFence(args []string, out, errOut io.Writer) int {
	c, err := parseFenceFlags(args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprintln(errOut, fenceUsage)
		return 0
	}
	if err != nil {
		_, _ = fmt.Fprintln(errOut, err)
		_, _ = fmt.Fprintln(errOut, fenceUsage)
		return 2
	}
	c.ceph.Log = slog.New(slog.NewTextHandler(errOut, nil))
	a, err := rbdruntime.NewAdmin(c.ceph)
	if err != nil {
		_, _ = fmt.Fprintln(errOut, err)
		return 1
	}
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	switch c.verb {
	case "list":
		obs, err := a.FenceObligations(ctx)
		if err != nil {
			_, _ = fmt.Fprintln(errOut, err)
			return 1
		}
		printObligations(out, obs)
	case "audit":
		incidents, err := a.AuditFences(ctx)
		for _, i := range incidents {
			_, _ = fmt.Fprintln(out, i.Message())
		}
		if err != nil {
			_, _ = fmt.Fprintln(errOut, err)
			return 1
		}
		if len(incidents) > 0 {
			return 3
		}
		_, _ = fmt.Fprintln(out, "every fence obligation's entry is listed, never to expire")
	case "release":
		got, err := a.ReleaseFence(ctx, c.release)
		if err != nil {
			_, _ = fmt.Fprintln(errOut, err)
			return 1
		}
		_, _ = fmt.Fprintf(out, "released %s\nremoved %s\nkept (another obligation needs them) %s\n",
			strings.Join(got.Obligations, " "), orNone(got.Removed), orNone(got.Kept))
	}
	return 0
}

func printObligations(out io.Writer, obs []rbdruntime.FenceObligation) {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "VOLUME\tHOLDER\tREASON\tSINCE\tINSTALLED\tINCIDENTS\tENTRIES")
	for _, o := range obs {
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%v\t%d\t%s\n", o.Volume, o.Holder, o.Reason, o.Since.Format(time.RFC3339), o.Installed, o.Incidents, strings.Join(o.Entries, ", "))
	}
	_ = w.Flush()
}

func orNone(s []string) string {
	if len(s) == 0 {
		return "none"
	}
	return strings.Join(s, " ")
}
