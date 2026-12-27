// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ectobase/ectobase-provider-ceph/internal/flaghelp"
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

The provider ends an obligation by itself once every OSD shows that it takes no
ticket of the client any more and has no connection of it: about 3 to 4 h after
the fence with Ceph's default ticket lifetime. It needs Ceph 20.2.4 or later.
With --end-fence-blocks=false it ends none by itself.

list shows every obligation, by id, the record's seq ("as of"), and what each
waits for (ENDS). audit
checks every entry and adds a missing one. release removes the named
obligations on the evidence you verified, and every entry no other
obligation needs; it is refused when an entry of one of them gained an
obligation after --as-of (list again, and verify that fence too).
EVIDENCE: unmapped (the attachment's device was unmapped and nothing of it
is outstanding), rebooted (its host rebooted), physically-fenced (its host
was fenced at the power or network and restarts under control), or forced:
you know none of that, and take the risk. A fenced client that lives then
writes again, beside the next holder, and destroys the volume. list shows what
was forced. A deleted user or Host, an expired Lease, elapsed time or a Ready
Host are not evidence.

An entry of a standing obligation found missing or shortened is a
data-integrity incident: FenceIntegrityHealthy is False until you
acknowledge its fence, which is refused until the entry is listed until
2106 again. incidents shows them; acknowledge confirms the exclusion is
restored. It resolves no volume: each volume the incident implicates stays
refused new access until you investigated its data and resolved it
(ectobase-ceph-volumeprovider volume --help).

The record lost (deleted, emptied or unreadable while
client.ectobase-fence-record claims its pool) is never written anew by a
provider: FenceIntegrityHealthy is False (FenceRecordLost), every Fence
fails and every new access is refused. reestablish-record writes it anew
once you followed the procedure in
https://ceph.ectobase.dev/operate/incidents/#lost-record: it adopts every
entry listed until 2106 as an obligation (holder "recovered") and opens a
record-lost incident, which you acknowledge once every fenced client is
verified cut off; it implicates every volume of the cluster.`

const volumeUsage = `usage: ectobase-ceph-volumeprovider volume integrity         --ceph-keyring=PATH --ceph-pool=POOL [--ceph-conf=PATH] [--ceph-user=NAME] [--fence-record-pool=POOL]
       ectobase-ceph-volumeprovider volume resolve-integrity (the same flags) --incident=ID --volume=VOLUME... --by=WHO --note=TEXT

A fence incident (fence incidents) implicates volumes: those of its
entry's obligations, or, for a record-lost incident or an entry of an
adopted ("recovered") obligation, every volume of the cluster's pools.
Each stays restricted, new access to it (Publish, Promote) refused on
every host, until you resolve it for that incident: a fence
acknowledgement restores the exclusion, never a volume's data.

integrity lists every volume an incident implicates, resolved or not
(exit status 3 while one is not). A deleted volume's restriction is
retired by the provider (disposition Deleted) once its RBD image is
verified permanently gone. resolve-integrity records that you
investigated the volumes' data and accept it, for the incident: who
(--by), what was checked (--note), and when. It is refused until the
incident's fence is acknowledged (fence acknowledge), and for a volume the
incident does not implicate. For a record-lost incident, run it with the
volume's own --ceph-pool.`

// fenceCommand is a parsed fence or volume subcommand.
type fenceCommand struct {
	cmd       string
	verb      string
	ceph      rbdruntime.Config
	release   rbdruntime.FenceRelease
	incidents []string
	resolve   rbdruntime.VolumeResolve
	note      string
	timeout   time.Duration
}

var (
	fenceVerbs  = []string{"list", "audit", "incidents", "release", "acknowledge", "reestablish-record"}
	volumeVerbs = []string{"integrity", "resolve-integrity"}
)

func parseFenceFlags(args []string) (*fenceCommand, error) {
	return parseAdminFlags("fence", fenceVerbs, args)
}

func parseVolumeFlags(args []string) (*fenceCommand, error) {
	return parseAdminFlags("volume", volumeVerbs, args)
}

// parseAdminFlags parses the operator's subcommand cmd (fence, volume),
// one of verbs.
func parseAdminFlags(cmd string, verbs, args []string) (*fenceCommand, error) {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		return nil, flag.ErrHelp
	}
	c := &fenceCommand{cmd: cmd, verb: args[0]}
	known := false
	for _, v := range verbs {
		known = known || v == c.verb
	}
	if !known {
		return nil, fmt.Errorf("%s %s: want one of %s", cmd, c.verb, strings.Join(verbs, ", "))
	}
	fs := flag.NewFlagSet(cmd+" "+c.verb, flag.ContinueOnError)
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
		fs.StringVar(&evidence, "evidence", "", "What you verified: unmapped, rebooted or physically-fenced; or forced, if nothing (required).")
		fs.StringVar(&c.note, "note", "", "What was verified, how, and by whom (required; recorded).")
	case "acknowledge":
		fs.Func("incident", "An incident's id, as incidents shows it; repeatable (required).", func(v string) error {
			c.incidents = append(c.incidents, v)
			return nil
		})
		fs.StringVar(&c.note, "note", "", "How the exclusion was verified restored, and by whom (required; recorded). It resolves no volume.")
	case "reestablish-record":
		fs.StringVar(&c.note, "note", "", "Why the record was lost, what was verified, and by whom (required; recorded).")
	case "resolve-integrity":
		fs.StringVar(&c.resolve.Incident, "incident", "", "The incident's id, as fence incidents shows it (required).")
		fs.Func("volume", "A volume the incident implicates, as volume integrity shows it; repeatable (required).", func(v string) error {
			c.resolve.Volumes = append(c.resolve.Volumes, v)
			return nil
		})
		fs.StringVar(&c.resolve.By, "by", "", "Who investigated the volumes' data and accepts it (required; recorded).")
		fs.StringVar(&c.resolve.Note, "note", "", "What was checked of the volumes' data, and the outcome (required; recorded).")
	}
	if err := flaghelp.Parse(fs, args[1:]); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("%s %s: unexpected arguments %v", cmd, c.verb, fs.Args())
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
	case "resolve-integrity":
		r := c.resolve
		if r.Incident == "" || len(r.Volumes) == 0 || strings.TrimSpace(r.By) == "" || strings.TrimSpace(r.Note) == "" {
			return nil, errors.New("volume resolve-integrity: --incident, --volume, --by and --note are required")
		}
	}
	return c, nil
}

// runFence runs a fence subcommand, printing to out, and returns the exit
// status.
func runFence(args []string, out, errOut io.Writer) int {
	c, err := parseFenceFlags(args)
	return runAdmin(c, err, fenceUsage, out, errOut)
}

// runVolume runs a volume subcommand, as runFence.
func runVolume(args []string, out, errOut io.Writer) int {
	c, err := parseVolumeFlags(args)
	return runAdmin(c, err, volumeUsage, out, errOut)
}

// runAdmin runs the parsed operator's subcommand c (parsing failed with
// err), printing to out, and returns the exit status.
func runAdmin(c *fenceCommand, err error, usage string, out, errOut io.Writer) int {
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprintln(errOut, usage)
		if err != flag.ErrHelp { // of one subcommand: it lists the flags
			_, _ = fmt.Fprintln(errOut, err)
		}
		return 0
	}
	if err != nil {
		_, _ = fmt.Fprintln(errOut, err)
		_, _ = fmt.Fprintln(errOut, usage)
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
		forced, err := a.ForcedReleases()
		if err != nil {
			return fail(err)
		}
		printObligations(out, obs, seq)
		printForced(out, forced)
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
	case "integrity":
		rs, err := a.VolumeRestrictions(ctx)
		if err != nil {
			return fail(err)
		}
		printRestrictions(out, rs)
		for _, r := range rs {
			if r.Resolved == nil && r.Deleted == nil {
				return 3
			}
		}
	case "resolve-integrity":
		got, err := a.ResolveVolumeIntegrity(ctx, c.resolve)
		if err != nil {
			return fail(err)
		}
		for _, r := range got {
			_, _ = fmt.Fprintf(out, "resolved volume %s for incident %s (by %s, %s)\n", r.Volume, r.Incident, r.By, r.At.Format(time.RFC3339))
		}
	}
	return 0
}

func printObligations(out io.Writer, obs []rbdruntime.FenceObligation, seq uint64) {
	_, _ = fmt.Fprintf(out, "as of %d\n", seq)
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tPOOL\tVOLUME\tCELL\tHOLDER\tREASON\tUPTO\tASSIGNMENT\tSINCE\tENTRY\tLISTED UNTIL\tINSTALLED\tSHARED WITH\tOPEN INCIDENTS\tENDS")
	for _, o := range obs {
		until := "not listed"
		if o.Until != nil {
			until = o.Until.Format(time.RFC3339)
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%v\t%s\t%s\t%s\n", o.ID, o.Pool, o.Volume, cmp.Or(o.Cell, "unknown"), o.Holder, o.Reason, o.UpTo, cmp.Or(o.Assignment, "none"),
			o.Since.Format(time.RFC3339), o.Entry, until, o.Installed, orNone(o.SharedWith), orNone(o.OpenIncidents), o.Ends)
	}
	_ = w.Flush()
}

// printForced prints the releases that were forced, if any: nobody knew that the clients
// were gone.
func printForced(out io.Writer, forced []rbdruntime.ForcedRelease) {
	if len(forced) == 0 {
		return
	}
	_, _ = fmt.Fprintln(out, "\nforced, without proof that the client was gone:")
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "AT\tOBLIGATIONS\tREMOVED\tNOTE")
	for _, f := range forced {
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", f.At.Format(time.RFC3339), strings.Join(f.Obligations, " "), orNone(f.Removed), f.Note)
	}
	_ = w.Flush()
}

func printIncidents(out io.Writer, ins []rbdruntime.FenceIncident) {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tAT\tKIND\tENTRY\tPOOLS\tVOLUMES\tREINSTALLED\tACKNOWLEDGED\tUNRESOLVED VOLUMES")
	for _, i := range ins {
		unresolved := orNone(i.Unresolved)
		if i.AllVolumes {
			unresolved = "every volume of the cluster (volume integrity lists them): " + unresolved
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%v\t%v\t%s\n", i.ID, i.At.Format(time.RFC3339), i.Kind, i.Entry,
			strings.Join(i.Pools, ","), strings.Join(i.Volumes, ","), i.Reinstalled, i.Acknowledged, unresolved)
	}
	_ = w.Flush()
}

func orNone(s []string) string {
	if len(s) == 0 {
		return "none"
	}
	return strings.Join(s, " ")
}

func printRestrictions(out io.Writer, rs []rbdruntime.VolumeRestriction) {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "VOLUME\tINCIDENT\tKIND\tAT\tFENCE ACKNOWLEDGED\tDISPOSITION\tSINCE\tBY / EVIDENCE\tNOTE")
	for _, r := range rs {
		disposition, since, by, note := "restricted", "", "", ""
		switch {
		case r.Resolved != nil:
			disposition, since, by, note = "Resolved", r.Resolved.At.Format(time.RFC3339), r.Resolved.By, r.Resolved.Note
		case r.Deleted != nil:
			disposition, since, by, note = "Deleted", r.Deleted.At.Format(time.RFC3339), "images "+orNone(r.Deleted.ImageIDs)+" ("+r.Deleted.Deletion+")", r.Deleted.Check
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%v\t%s\t%s\t%s\t%s\n", r.Volume, r.Incident, r.Kind, r.At.Format(time.RFC3339), r.FenceAcknowledged, disposition, since, by, note)
	}
	_ = w.Flush()
}
