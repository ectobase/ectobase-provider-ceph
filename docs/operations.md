# Operating ectobase-provider-ceph

## The provider's cephx user

`ectobase-ceph-volumepoollet` acts as one cephx user (`--ceph-user`, keyring
`--ceph-keyring`). It creates and deletes the per-attachment users, blocklists
fenced clients and reads the monitors' session lists, so it needs:

```
ceph auth get-or-create client.ectobase \
  mon 'allow *' \
  osd 'profile rbd pool=<pool>' \
  mgr 'profile rbd pool=<pool>'
```

`mon 'allow *'` is required: `auth get-or-create` with arbitrary caps,
`auth rm`, `osd blocklist add` and the `sessions` tell command are all
monitor operations.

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
| `--state-dir` | `/var/lib/ectobase-ceph` | scratch for qcow2 imports, and the conf `qemu-img` uses |
| `--qemu-img` | `qemu-img` | must be built with the rbd driver |
| `--plain-http-registry` | none | registries reached over HTTP (repeatable; tests only) |
| `--runtime-endpoint` | `unix:///run/ectobase/ceph-volume-runtime.sock` | the in-process VolumeRuntime's socket |
| `--lock-timeout` | `30s` | how long a call waits for a volume's record lock |

The other core flags (`--kubeconfig`, `--pool-labels`, `--reachable-from`,
`--resync-interval`, `--call-timeout`, `--leader-elect`,
`--leader-election-namespace`, `--metrics-bind-address`) keep core's
meaning. Every VolumeClass whose provisioner equals `--provisioner` is
served; class parameters are ignored.

Requirements:
- **qemu-img with rbd**, and util-linux **`prlimit`** in `PATH`: every
  `qemu-img` runs under CPU-time and address-space limits, without core
  dumps, with `PATH` as its only environment.
- **Scratch space** in `--state-dir`: a qcow2 import writes its layer there,
  at most `size + size/16 + 64 MiB` for a volume of `size` bytes; a larger
  layer fails the volume with `SOURCE_TOO_LARGE`. Leftover scratch files of
  an interrupted import are removed at start.

Imports: a sourced Volume is pulled with the credentials of its pull Secret,
which core's volumepoollet sends on every poll. Credentials are never
written to Ceph or logged. A provider restart in the middle of an import
restarts it from scratch on the next poll, pinned to the manifest digest the
first attempt resolved. A source that is no acceptable disk fails the
volume with `SOURCE_INVALID` (core shows it as `SourceRejected`), one that is
too large with `SOURCE_TOO_LARGE`, one that cannot be pulled with no reason;
see the [README](../README.md#imports).

## ectobase-ceph-volumenode

One per host, next to core's poollet (`--volume-node-endpoint` = this
`--endpoint`).

| Flag | Default | Meaning |
|---|---|---|
| `--endpoint` | `unix:///run/ectobase/ceph-volume-node.sock` | the VolumeNode socket |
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
  `CEPH_KEYRING` or `CEPH_ARGS` override the staging's own conf.
- **Socket access.** Without `--socket-group` the state and staging
  directories are 0700 and the sockets 0600: the hypervisor must run as the
  agent's user. With `--socket-group=<group>` (e.g. `kvm`) the directories are
  0710 and the sockets 0660 of that group; the agent must be a member. The
  keyrings and `ceph.conf` stay 0600 either way.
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
are logged and left alone until an Unstage for them.

## Fencing

`Fence(volume, up_to)` raises the volume's watermark, deletes the cephx users
of the holders at or below it and blocklists their clients' addresses. The
clients are found through the image's watchers, whose global ids are mapped
to user names through every monitor's session list. A blocked daemon's I/O
fails at once; the blocklist entry expires after an hour, by which time the
user no longer exists.
