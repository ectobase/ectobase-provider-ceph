# Operating ectobase-provider-ceph

## The pool

One RADOS pool per VolumePool, with the rbd application, holding ectobase
volumes only: snapshot ids are pool-wide, and an attachment's key can make
snapshots of its own image (see the README's *Security*). Set a quota
(`ceph osd pool set-quota <pool> max_bytes ...`): a key can also write data
objects past its image's end, and allocate snapshot ids its image's header
does not name, which only the quota bounds until the volume is deleted.
The snapshots the header names are removed by the provider (*Snapshots*
below). Ceph quotas apply per pool, not per namespace: to keep one
tenant's objects from filling the pool for the others, give each tenant
class (or large tenant) a VolumePool, and so a pool and a quota, of its
own.

The pool cannot be shared with snapshot-based mirroring (`rbd mirror`
snapshot mode) or a backup tool that snapshots its images: the snapshot
reaper removes every snapshot id an image's header names, and a holder can
write its header (omap keys included), so it can name any snapshot id of
the pool, another tool's too.

### Snapshots

ectobase makes no snapshots; every snapshot of a volume's image is a
holder's, which no cap can refuse, and pins data in the pool. The provider
removes them all (the ids from the pool, a batch at a time, then the
header's entries): at each Publish, Unpublish and Fence for up to 5 s, and
for every READY volume every `--snapshot-reap-interval`. It logs each
volume it reaped (`removed snapshots a holder made`), and an image whose
size or features differ from its record (`the image differs from its
record`): both mean a holder used its key beyond serving its disk.

### Deleting a volume

DeleteVolume revokes every key of the volume and marks it `DELETING`, then
purges its namespace without holding the record's lock: the objects that
exist (listed: the image's size, which a holder can grow, does not matter),
then the snapshot ids. A call purges for at most `--purge-budget`, or three
quarters of its deadline, then answers `Unavailable`, and the next call
goes on; the one that finishes drops the record and the namespace. The
OSDs trim the removed snapshots' clones in the background. A CreateVolume
of the same id between the record's drop and the namespace's removal would
have its new volume removed by a retried DeleteVolume; core never reuses a
volume id, so this cannot happen under core.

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
`auth rm`, `osd blocklist add`, `osd blocklist range add`, `mon dump` and the `sessions` tell command are all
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
| `--blocklist-duration` | `2h30m` | the least time a revoked client, and a lost host's addresses, stay on the OSD blocklist; the time itself is read from the cluster (*Fencing*, *Blocklist expiry*) |
| `--storage-cidr` | none (any) | a storage network of the hosts (repeatable): a lost host's addresses outside every one are logged and not fenced |
| `--fence-blocklists-hosts` | off | Fence also blocklists the whole IP (`ip:0/0`) of each fenced client, for every reason; a lost host's addresses from core are blocklisted without it (see *Fencing*) |
| `--fence-session-grace` | `10s` | how long Fence waits before it judges again a watcher or lock owner without a monitor session (*Fencing*) |
| `--purge-budget` | `20s` | how long one DeleteVolume purges before it answers `Unavailable` (*Deleting a volume*) |
| `--snapshot-reap-interval` | `10m` | how often every volume's snapshots are removed; negative: only at Publish, Unpublish and Fence (*Snapshots*) |
| `--import-min-throughput` | `1048576` | bytes per second a layer download must average over each window, else the attempt fails (retried); negative: no floor |
| `--import-throughput-window`, `--import-throughput-grace` | `1m`, `1m` | the window the floor is averaged over, and how long after the download's start it applies |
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
  as its parent-death signal, armed from a thread kept for its lifetime
  (the signal follows the thread that forked the child). It never sees the provider's keyring. Running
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
a failure of the provider's side or the network (a registry sending under
`--import-min-throughput` too) is retried after the backoff,
`--max-import-attempts` times; see the [README](../README.md#imports).
The floor bounds a slow registry, not a patient one: a registry sending at
exactly 1 MiB/s holds a slot for `--import-timeout` (6 h) per attempt, about
30 h over 5 attempts. Slots have no per-tenant share (a known gap): lower
`--import-timeout` to the largest image's time at the floor, or raise the
floor, if tenants may fill the slots.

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
one) restarts the daemon with the new key, once a probe daemon
(`probe.sock` in the staging's directory) opened the volume with it; a key
the probe fails with is `CONFLICT`, and the running daemon keeps its key.

## Fencing

`Fence(volume, up_to)` raises the volume's watermark and, for every holder
at or below it:
- revokes its cephx user: blocklists the address of every monitor session
  of the user (the `sessions` of the monitors in quorum), deletes the user,
  and blocklists any session opened in between. Deleting a user alone ends none of its
  sessions: a client keeps its connections and its service tickets, which
  carry its caps;
- blocklists every watcher of the image that is a fenced attachment's
  client, or has no monitor session left (a client cut off from the
  monitors, or dead), and the image's exclusive-lock owner under the same
  rule, and breaks that lock. A client without a session is judged again
  after `--fence-session-grace`, from the sessions read anew: a live holder
  between monitors during a failover has one again by then, and is spared
  unless it is fenced;
- waits for the OSD map that lists the entries.

**The guarantee:** when Fence returns, every client of a fenced user that
has a monitor session, watches the image or owns its lock is cut off: its
I/O fails with `-108`; each OSD refuses it once it has the new OSD map,
which the next holder's operations carry. Unpublish revokes the same way,
so a released key's open sessions end too.

**A lost host** (reasons `HostLost` and `PoolLost`): core sends the host's
storage-network addresses in `host_addresses`, and Fence first blocklists
each (`ceph osd blocklist range add <ip>/32 <expire>`, or `/128`) for the
blocklist expiry (below), then waits for the OSD map.
**The guarantee:** when the Fence of a lost host returns, every Ceph client
at the host's storage addresses is cut off, whatever it holds: also one
with no monitor session, watch or lock at the time (a partitioned client,
which can come back with tickets that still work), and every other
volume's daemons on that host. The provider defends itself against a wrong
address list (a compromised or misconfigured poollet writes its own Host's
addresses); it skips, with an error in its log (`not blocklisting a lost
host's address`), and fences the rest:
- a range wider than one address (`127.0.0.4/30` would cut off a healthy
  client at `127.0.0.6`): only a plain IP, or a `/32` or `/128`, is fenced;
- an address outside every `--storage-cidr`, when set;
- any address of the provider's host, on every interface;
- any address of a monitor, mgr or OSD in the cluster maps (`mon dump`,
  `mgr dump`, `osd dump`: public, cluster and heartbeat, v1 and v2). A
  hyperconverged host, whose storage address is an OSD's, is therefore not
  fenced by address;
- an address Ceph refuses as invalid (`EINVAL`); any other error fails the
  Fence, and core retries it.

A repeated Fence adds the entries again (Ceph keeps an entry that is
listed, with its first expiry). Unfence removes none: the host is lost, and
the entries expire. To readmit a recovered host earlier, list them (`ceph
osd blocklist ls`, the `cidr:` entries) and remove each (`ceph osd
blocklist range rm <ip>/32`), once its clients are gone.

**In production**, give every poollet core's `--storage-address` for each
of its host's storage-network addresses: without it the poollet reports the
addresses it detects, `docker0` and shared VIPs included (core drops an
address another live host reports, and the provider those above). Set
`--storage-cidr` here to the storage networks, too. Core keeps a lost host
unschedulable for `--lost-host-quarantine` (default 3 h) after it was lost:
that must be at least the blocklist expiry (below), or a returned host
would be scheduled while its addresses are still blocklisted, and the
volumes staged there would fail.

**Manual and Migration fences** run while the host is alive, and core
sends no addresses for them: they cut off the fenced holders' sessions,
watches and locks only. **The limit** there: a client of a fenced user with
no monitor session that neither watches nor locks the image (a
hand-written client that dropped its monitor session) is invisible to
Fence. It keeps its open OSD connections, and can open new ones while its
tickets last; it can renew none. `--fence-blocklists-hosts` blocklists the
whole IP of every address Fence blocklists (never the provider host's or a
Ceph daemon's), for every reason: every Ceph client on that host is cut
off, the other volumes' daemons there too. Otherwise fence the host at the
network.

**Monitors.** Revocation reads the sessions of the monitors in quorum
(`quorum_status`): a monitor down or out of quorum serves no client, whose
sessions move to the others, so it fails no Fence, Unpublish or
DeleteVolume. Just after a monitor died the others may still count it in
quorum for some seconds: a monitor in quorum that does not answer is asked
again, the quorum read anew each time, until it answers or leaves the
quorum, for at most a minute (Fence took 16 s in the test that kills one of
three monitors); one in quorum that stays unreachable fails the call, as it
may serve clients the provider cannot see. The answer may miss a client
between monitors at both reads; that is safe as far as the guarantee
goes: such a client has no session, and is caught by its watch or lock, or
not at all, like any client without one.

**Blocklist expiry.** Every entry the provider adds (revocations, a lost
host's addresses) lasts

    ms_connection_idle_timeout (the OSDs') + 2 × auth_service_ticket_ttl (the monitors') + 30 min

and at least `--blocklist-duration` (2 h 30 min). With Ceph's defaults (15
min, 1 h) that is 2 h 45 min. A revoked client keeps its service tickets:
an OSD accepts one as long as the rotating secret that sealed it is current
or previous, up to twice the ttl after its issue (it does not check the
ticket's own expiry). And it keeps its open OSD connections: they were
authorized when opened, the user's deletion does not end them, and an OSD
closes one only once it has been idle for `ms_connection_idle_timeout`. So
the ticket ttl alone bounds nothing: on a real cluster a fenced client
wrote six times the ttl after the Fence. The provider reads both options
from the configuration database (`ceph config get osd
ms_connection_idle_timeout`, `ceph config get mon auth_service_ticket_ttl`,
and the largest value `ceph config dump` has for one OSD or monitor, or
globally), at most once a minute; it logs the result at startup and when it
changes, as the message `blocklist expiry` with the fields `expire`,
`ms_connection_idle_timeout`, `auth_service_ticket_ttl` and `floor`, and
with every lost host's address it fences (`expire`). Options set in a
daemon's local `ceph.conf` are not seen: raise `--blocklist-duration` for
them. With `ms_connection_idle_timeout` 0, connections never idle out and
nothing bounds them; the provider warns. A client that keeps an OSD
connection busy past the expiry (a hostile one can) is served again once
its entry expired: fence such a host at the network. Check core's
`--lost-host-quarantine` against the logged `expire`.

A watcher that is another live client's, even one of the provider's own
user, is never blocklisted by DeleteVolume; it is `IN_USE`.
