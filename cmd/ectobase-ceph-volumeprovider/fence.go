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

const fenceUsage = `usage: ectobase-ceph-volumeprovider fence list        --ceph-keyring=PATH --ceph-pool=POOL [--ceph-conf=PATH] [--ceph-user=NAME] [--fence-record-pool=POOL]
       ectobase-ceph-volumeprovider fence audit       (the same flags)
       ectobase-ceph-volumeprovider fence incidents   (the same flags)
       ectobase-ceph-volumeprovider fence release     (the same flags) --obligation=ID... --as-of=SEQ --evidence=EVIDENCE --note=TEXT
       ectobase-ceph-volumeprovider fence acknowledge (the same flags) --incident=ID... --note=TEXT
       ectobase-ceph-volumeprovider fence reestablish-record (the same flags) --note=TEXT

A fence obligation keeps a fenced client's OSD blocklist entry until 2106
(2106-02-07T06:28:15Z, the latest expiry Ceph represents): a krbd client
writes again once its entry is gone. The record is the Ceph cluster's, shared
by every VolumePool's provider on it.

list shows every obligation, by id, and the record's seq ("as of"). audit
checks every entry and adds a missing one. release removes the named
obligations on the evidence you verified, and every entry no other
obligation needs; it is refused when an entry of one of them gained an
obligation after --as-of (list again, and verify that fence too).
EVIDENCE: unmapped (the attachment's device was unmapped and nothing of it
is outstanding), rebooted (its host rebooted), physically-fenced (its host
was fenced at the power or network and restarts under control). A deleted
user or Host, an expired Lease, elapsed time or a Ready Host are not
evidence.

An entry of a standing obligation found missing or shortened is a
data-integrity incident: FenceIntegrityHealthy is False until you
acknowledge it, which is refused until the entry is listed until 2106 again.
incidents shows them; acknowledge closes them after you checked the
volumes' data.

The record lost (deleted, emptied or unreadable while
client.ectobase-fence-record claims its pool) is never written anew by a
provider: FenceIntegrityHealthy is False (FenceRecordLost), every Fence
fails and every new access is refused. reestablish-record writes it anew
once you followed the procedure in docs/operations.md: it adopts every
entry listed until 2106 as an obligation (holder "recovered") and opens a
record-lost incident, which you acknowledge once every fenced client is
verified cut off.`

// fenceCommand is a parsed fence subcommand.
type fenceCommand struct {
	verb      string
	ceph      rbdruntime.Config
	release   rbdruntime.FenceRelease
	incidents []string
	note      string
	timeout   time.Duration
}

var fenceVerbs = []string{"list", "audit", "incidents", "release", "acknowledge", "reestablish-record"}

func parseFenceFlags(args []string) (*fenceCommand, error) {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		return nil, flag.ErrHelp
	}
	c := &fenceCommand{verb: args[0]}
	known := false
	for _, v := range fenceVerbs {
		known = known || v == c.verb
	}
	if !known {
		return nil, fmt.Errorf("fence %s: want one of %s", c.verb, strings.Join(fenceVerbs, ", "))
	}
	fs := flag.NewFlagSet("fence "+c.verb, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&c.ceph.ConfPath, "ceph-conf", "/etc/ceph/ceph.conf", "ceph.conf of the cluster.")
	fs.StringVar(&c.ceph.KeyringPath, "ceph-keyring", "", "Keyring of --ceph-user (required).")
	fs.StringVar(&c.ceph.User, "ceph-user", "admin", "cephx user, without \"client.\": the provider's.")
	fs.StringVar(&c.ceph.Pool, "ceph-pool", "", "RADOS pool of a VolumePool of the cluster (required).")
	fs.StringVar(&c.ceph.FenceRecordPool, "fence-record-pool", "", "RADOS pool of the cluster's fence record. Empty: --ceph-pool.")
	fs.DurationVar(&c.timeout, "timeout", 2*time.Minute, "How long the command may take.")
	var evidence string
	switch c.verb {
	case "release":
		fs.Func("obligation", "An obligation's id, as list shows it; repeatable (required).", func(v string) error {
			c.release.Obligations = append(c.release.Obligations, v)
			return nil
		})
		fs.Uint64Var(&c.release.AsOf, "as-of", 0, "The record's seq when you listed the obligations (list's \"as of\"; required).")
		fs.StringVar(&evidence, "evidence", "", "What you verified: unmapped, rebooted or physically-fenced (required).")
		fs.StringVar(&c.note, "note", "", "What was verified, how, and by whom (required; recorded).")
	case "acknowledge":
		fs.Func("incident", "An incident's id, as incidents shows it; repeatable (required).", func(v string) error {
			c.incidents = append(c.incidents, v)
			return nil
		})
		fs.StringVar(&c.note, "note", "", "What was checked of the volumes' data, and by whom (required; recorded).")
	case "reestablish-record":
		fs.StringVar(&c.note, "note", "", "Why the record was lost, what was verified, and by whom (required; recorded).")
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
	switch c.verb {
	case "release":
		c.release.Evidence, c.release.Note = rbdruntime.Evidence(evidence), c.note
		if len(c.release.Obligations) == 0 || c.release.AsOf == 0 || evidence == "" || strings.TrimSpace(c.note) == "" {
			return nil, errors.New("fence release: --obligation, --as-of, --evidence and --note are required")
		}
	case "acknowledge":
		if len(c.incidents) == 0 || strings.TrimSpace(c.note) == "" {
			return nil, errors.New("fence acknowledge: --incident and --note are required")
		}
	case "reestablish-record":
		if strings.TrimSpace(c.note) == "" {
			return nil, errors.New("fence reestablish-record: --note is required")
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
	fail := func(err error) int {
		_, _ = fmt.Fprintln(errOut, err)
		return 1
	}
	if c.verb == "audit" || c.verb == "incidents" {
		// A lost record holds no incidents to show: its loss is the
		// condition.
		if fi, err := a.FenceIntegrity(ctx); err == nil && fi.Reason == rbdruntime.ReasonFenceRecordLost {
			_, _ = fmt.Fprintf(out, "FenceIntegrityHealthy=False (%s): %s\n", fi.Reason, fi.Message)
			return 3
		}
	}
	switch c.verb {
	case "list":
		obs, seq, err := a.FenceObligations(ctx)
		if err != nil {
			return fail(err)
		}
		printObligations(out, obs, seq)
	case "audit":
		incidents, err := a.AuditFences(ctx)
		for _, i := range incidents {
			_, _ = fmt.Fprintln(out, i.Message())
		}
		if err != nil {
			return fail(err)
		}
		fi, err := a.FenceIntegrity(ctx)
		if err != nil {
			return fail(err)
		}
		_, _ = fmt.Fprintln(out, "every fence obligation's entry is listed until 2106")
		if !fi.Healthy {
			_, _ = fmt.Fprintf(out, "FenceIntegrityHealthy=False (%s): %s\n", fi.Reason, fi.Message)
			return 3
		}
	case "incidents":
		ins, err := a.FenceIncidents(ctx)
		if err != nil {
			return fail(err)
		}
		fi, err := a.FenceIntegrity(ctx)
		if err != nil {
			return fail(err)
		}
		printIncidents(out, ins)
		_, _ = fmt.Fprintf(out, "FenceIntegrityHealthy=%v (%s)\n", fi.Healthy, fi.Reason)
		if !fi.Healthy {
			return 3
		}
	case "release":
		got, err := a.ReleaseFence(ctx, c.release)
		if err != nil {
			return fail(err)
		}
		_, _ = fmt.Fprintf(out, "released %s\nremoved %s\nkept (another obligation needs them) %s\n",
			strings.Join(got.Obligations, " "), orNone(got.Removed), orNone(got.Kept))
	case "acknowledge":
		got, err := a.AcknowledgeIncident(ctx, c.incidents, c.note)
		if err != nil {
			return fail(err)
		}
		for _, i := range got {
			_, _ = fmt.Fprintf(out, "acknowledged %s (%s %s)\n", i.ID, i.Kind, i.Entry)
		}
	case "reestablish-record":
		got, err := a.ReestablishRecord(ctx, c.note)
		if err != nil {
			return fail(err)
		}
		_, _ = fmt.Fprintf(out, "re-established the fence record\nadopted %d entries listed until 2106: %s\npreserved the lost record as %s\n%s\n",
			len(got.Entries), orNone(got.Entries), orNone(strings.Fields(got.Preserved)), got.Incident.Message())
	}
	return 0
}

func printObligations(out io.Writer, obs []rbdruntime.FenceObligation, seq uint64) {
	_, _ = fmt.Fprintf(out, "as of %d\n", seq)
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tPOOL\tVOLUME\tHOLDER\tREASON\tUPTO\tSINCE\tENTRY\tLISTED UNTIL\tINSTALLED\tSHARED WITH\tOPEN INCIDENTS")
	for _, o := range obs {
		until := "not listed"
		if o.Until != nil {
			until = o.Until.Format(time.RFC3339)
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\t%v\t%s\t%s\n", o.ID, o.Pool, o.Volume, o.Holder, o.Reason, o.UpTo,
			o.Since.Format(time.RFC3339), o.Entry, until, o.Installed, orNone(o.SharedWith), orNone(o.OpenIncidents))
	}
	_ = w.Flush()
}

func printIncidents(out io.Writer, ins []rbdruntime.FenceIncident) {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tAT\tKIND\tENTRY\tPOOLS\tVOLUMES\tREINSTALLED\tACKNOWLEDGED")
	for _, i := range ins {
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%v\t%v\n", i.ID, i.At.Format(time.RFC3339), i.Kind, i.Entry,
			strings.Join(i.Pools, ","), strings.Join(i.Volumes, ","), i.Reinstalled, i.Acknowledged)
	}
	_ = w.Flush()
}

func orNone(s []string) string {
	if len(s) == 0 {
		return "none"
	}
	return strings.Join(s, " ")
}
