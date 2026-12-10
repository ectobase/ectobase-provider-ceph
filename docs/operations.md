# Operating ectobase-provider-ceph

## The pool

One RADOS pool per VolumePool, with the rbd application, holding ectobase
volumes only: snapshot ids are pool-wide, and an attachment's key can make
snapshots of its own image (see the README's *Security*). Set a quota
(`ceph osd pool set-quota <pool> max_bytes ...`): a key can also write data
objects past its image's end, which only the quota bounds until the
volume is deleted.

## The provider's cephx user

`ectobase-ceph-volumepoollet` acts as one cephx user (`--ceph-user`, keyring
`--ceph-keyring`). It creates and deletes the per-attachment and per-import
users, blocklists revoked clients, reads the monitors' session lists, breaks
a fenced client's image lock and purges deleted volumes' snapshots, so it
needs:

```
ceph auth get-or-create client.ectobase \
  mon 'allow *' \
  osd 'profile rbd pool=<pool>' \
  mgr 'profile rbd pool=<pool>'
```

`mon 'allow *'` is required: `auth get-or-create` with arbitrary caps,
`auth rm`, `osd blocklist add` and the `sessions` tell command are all
monitor operations. `osd 'profile rbd pool=<pool>'` covers every namespace
of the pool, the records' `_ectobase-system` too. (A test runs the provider
as such a user: `TestTheDocumentedProviderCapsSuffice`.)

The keys it hands out:

| User | Caps |
|---|---|
| `client.ecto-<attachment>` | `mon 'allow r'`; OSD: its image's objects only (README, *Security*); `rx` for a read-only publish |
| `client.ectoimport.<volume>.<attempt>` | the same, read-write, for one qcow2 import's `qemu-img`; revoked when the import attempt ends |

## ectobase-ceph-volumepoollet

One per VolumePool, next to central (leader election picks one active
instance).

| Flag | Default | Meaning |
|---|---|---|
| `--pool`, `--provisioner`, `--capacity` | required | as core's `ectobase-volumepoollet` |
| `--ceph-conf` | `/etc/ceph/ceph.conf` | the cluster |
| `--ceph-keyring` | required | the provider user's keyring |
| `--ceph-user` | `admin` | the provider user, without `client.` |
| `--ceph-pool` | required | RADOS pool with the rbd application |
| `--state-dir` | `/var/lib/ectobase-ceph` | one directory per running qcow2 import: its scratch file, its user's keyring and conf |
| `--qemu-img` | `qemu-img` | must be built with the rbd driver |
| `--prlimit` | `prlimit` | util-linux `prlimit`, which runs `qemu-img` under limits |
| `--plain-http-registry` | none | registries reached over HTTP (repeatable; tests only) |
| `--allowed-registry` | none (all) | a host, or host:port, an import may reach (repeatable): every registry, and the token services and blob stores they redirect to |
| `--registry-idle-timeout` | `2m` | how long a layer download may receive nothing, and a source's resolution may take |
| `--import-timeout` | `6h` | how long one import attempt may take |
| `--max-import-attempts` | `5` | failed attempts before the volume is `FAILED` |
| `--import-retry-backoff` | `30s` | the wait after a failed attempt, doubled per failed attempt (up to 32 times) |
| `--max-concurrent-imports` | `4` | imports running at once; more wait, `PROVISIONING` |
| `--blocklist-duration` | `2h` | how long a revoked client stays on the OSD blocklist; must exceed the cluster's `auth_service_ticket_ttl` (1 h by default) |
| `--fence-blocklists-hosts` | off | Fence also blocklists the whole IP (`ip:0/0`) of each fenced client (see *Fencing*) |
| `--runtime-endpoint` | `unix:///run/ectobase/ceph-volume-runtime.sock` | the in-process VolumeRuntime's socket, mode 0600 |
| `--lock-timeout` | `30s` | how long a call waits for a volume's record lock |

The other core flags (`--kubeconfig`, `--pool-labels`, `--reachable-from`,
`--resync-interval`, `--call-timeout`, `--leader-elect`,
`--leader-election-namespace`, `--metrics-bind-address`) keep core's
meaning. Every VolumeClass whose provisioner equals `--provisioner` is
served; class parameters are ignored.

Requirements:
- **qemu-img with rbd**, and util-linux **`prlimit`**: every `qemu-img` runs
  under CPU-time and address-space limits, without core dumps, with `PATH`
  as its only environment, as its import's own cephx user, and with SIGKILL
  as its parent-death signal. It never sees the provider's keyring. Running
  the volumepoollet (or `qemu-img` through a wrapper `--qemu-img`) under a
  separate uid, or in a sandbox (systemd `DynamicUser=`, `ProtectSystem=`,
  bubblewrap), is a further recommendation: `qemu-img` parses untrusted
  images.
- **Scratch space** in `--state-dir`: a qcow2 import writes its layer there,
  at most `size + size/16 + 64 MiB` for a volume of `size` bytes; a larger
  layer fails the volume with `SOURCE_TOO_LARGE`. Leftover directories of
  an interrupted import are removed at start.
- **Egress.** A tenant names the source, so the provider fetches whatever
  URL it is given, an internal service's too. Set `--allowed-registry` to
  the registries you serve (and their token and blob hosts), or filter the
  provider's egress (a firewall or an egress proxy that allows only the
  registries): it must not reach the cluster's internal services, cloud
  metadata endpoints or the Ceph network beyond what librados needs. A
  volume's message names the kind of a pull failure only, never what the
  remote answered; the provider's log has the details.

Imports: a sourced Volume is pulled with the credentials of its pull Secret,
which core's volumepoollet sends on every poll. Credentials are never
written to Ceph or logged. A provider restart in the middle of an import
restarts it from scratch on the next poll, pinned to the manifest digest the
first attempt resolved. A source that is no acceptable disk fails the
volume with `SOURCE_INVALID` (core shows it as `SourceRejected`), one that is
too large with `SOURCE_TOO_LARGE`, one that cannot be pulled with no reason;
a failure of the provider's side or the network is retried after the
backoff, `--max-import-attempts` times; see the [README](../README.md#imports).

Recovery: a provider whose own connection is blocklisted (by an operator,
or another provider) reconnects as a new client on the first `-108`
(`ESHUTDOWN`) answer; its Probe does an OSD operation, so it reports not
ready until then. A provider never blocklists a client it cannot prove its
own import's.

## ectobase-ceph-volumenode

One per host, next to core's poollet (`--volume-node-endpoint` = this
`--endpoint`).

| Flag | Default | Meaning |
|---|---|---|
| `--endpoint` | `unix:///run/ectobase/ceph-volume-node.sock` | the VolumeNode socket, mode 0600 |
| `--state-dir` | `/run/ectobase/ceph-volumenode` | node state (`node.json`) and stagings (`att/<attachment>/`) |
| `--qemu-storage-daemon` | `qemu-storage-daemon` | must be built with the rbd driver |
| `--socket-group` | none | group that may open the vhost-user-blk sockets |
| `--start-timeout`, `--stop-timeout` | `30s`, `10s` | daemon start, and SIGTERM to SIGKILL |
| `--log-level` | `info` | `debug`, `info`, `warn` or `error` |

Requirements:
- **Short state directory.** Each staging's socket is
  `<state-dir>/att/<attachment>/vhost.sock`, with the state directory's
  symlinks resolved, and unix socket paths are limited to 107 bytes. With
  36-character attachment UIDs the state directory must be at most 55 bytes;
  a longer path is refused per Stage with `InvalidArgument`.
- **qemu with rbd.** Distribution qemu packages often build without rbd (in
  nixpkgs, use `qemu_full`, or `qemu-utils` overridden with
  `cephSupport = true`).
- **Environment.** Daemons are started with `PATH` only: librados would let
  `CEPH_KEYRING` or `CEPH_ARGS` override the staging's own conf. The
  staging's conf sets `rbd_blocklist_on_break_lock = false`: the
  attachment's key may not blocklist.
- **Socket access.** The VolumeNode socket is 0600, whatever the umask. The
  vhost-user-blk sockets: without `--socket-group` the state and staging
  directories are 0700 and the sockets 0600, so the hypervisor must run as
  the agent's user. With `--socket-group=<group>` (e.g. `kvm`) the
  directories are 0710 and the sockets 0660 of that group; the agent must be
  a member. The keyrings and `ceph.conf` stay 0600 either way.
- **Not as root.** The agent and its daemons need no privilege: run the unit
  as a dedicated user (e.g. `ectobase-volumenode`) in the hypervisor's
  group, with `--socket-group` set to that group, and give it
  `/run/ectobase` (`RuntimeDirectory=`); the example unit shows how.
- **systemd: `KillMode=process`.** The daemons run in their own process
  groups and must survive a restart of the agent, which re-adopts them from
  their pidfiles. With systemd's default `KillMode=control-group`, stopping
  the unit kills every staged volume's daemon. The example unit is
  [deploy/systemd/ectobase-ceph-volumenode.service](../deploy/systemd/ectobase-ceph-volumenode.service).
- **Reboot.** The state directory is on `/run`, a tmpfs: a reboot clears the
  node's tombstones, active epochs and released stagings together with the
  daemons, which die with the host. The central tier keeps its fencing.
  Until a reboot, released stagings and tombstones grow by one small entry
  per attachment staged.

Restart: a restarted agent re-adopts each served staging's daemon (its pid's
command line must name the socket, and its executable the configured
`qemu-storage-daemon` by base name). A staging persisted as pending, whose
daemon had not yet served its socket, is not adopted: the next Stage
restarts it, an Unstage removes it. Orphan directories without a staging
are logged and left alone until an Unstage for them. A repeated Stage
identical but for its key (a re-Publish after Fence and Unfence issues a new
one) restarts the daemon with the new key.

## Fencing

`Fence(volume, up_to)` raises the volume's watermark and, for every holder
at or below it:
- revokes its cephx user: blocklists the address of every monitor session
  of the user (all monitors' `sessions`), deletes the user, and blocklists
  any session opened in between. Deleting a user alone ends none of its
  sessions: a client keeps its connections and its service tickets, which
  carry its caps;
- blocklists every watcher of the image that is a fenced attachment's
  client, or has no monitor session left (a client cut off from the
  monitors, or dead), and the image's exclusive-lock owner under the same
  rule, and breaks that lock;
- waits for the OSD map that lists the entries.

**The guarantee:** when Fence returns, every client of a fenced user that
has a monitor session, watches the image or owns its lock is cut off: its
I/O fails with `-108`; each OSD refuses it once it has the new OSD map,
which the next holder's operations carry. Unpublish revokes the same way,
so a released key's open sessions end too.

**The limit:** a client of a fenced user with no monitor session that
neither watches nor locks the image (a hand-written client that dropped its
monitor session, or a host cut off from the monitors but not from the OSDs)
is invisible to Fence. It keeps its open OSD connections, and can open new
ones while its tickets last (`auth_service_ticket_ttl`, default 1 h); it can
renew none. For the recovery of a lost host, `--fence-blocklists-hosts`
blocklists the whole IP of every address Fence blocklists (never the
provider's own): every Ceph client on that host is cut off, the other
volumes' daemons there too. Otherwise fence the host at the network (its
port, its power) before recovery.

Blocklist entries last `--blocklist-duration` (default 2 h): longer than a
ticket issued before the fence lives, and the user is gone, so nothing of
the fenced client authenticates again. A watcher that is another live
client's, even one of the provider's own user, is never blocklisted by
DeleteVolume; it is `IN_USE`.
