# Operating ectobase-provider-ceph

## Deployment: systemd or Kubernetes

Both are supported, for each part.

- **systemd**: the volumeplugin's example unit is
  [deploy/systemd](../deploy/systemd/ectobase-ceph-volumeplugin.service); run
  the volumeprovider the same way next to central, with its flags below.
- **Kubernetes**: the Helm chart
  [deploy/helm/ectobase-provider-ceph](../deploy/helm/ectobase-provider-ceph),
  images `ghcr.io/ectobase/ectobase-ceph-volumeprovider` and
  `…-volumeplugin` (`make images`; set `image.tag` to the revision it prints).
  - `volumePools[]`: one volumeprovider Deployment per VolumePool, in
    central, in the namespace `ectobase-providers` whatever the release's
    (see *Provider identity*), with the Secrets of its `ceph.conf` (key
    `ceph.conf`) and the provider user's keyring (key `keyring`), both in
    `ectobase-providers`. It runs as uid 65532 with a
    read-only root; `--state-dir` (the imports' scratch space) is an
    emptyDir unless `volumeprovider.stateVolume` names a larger volume.
  - The volumeprovider's RBAC in central is core's ClusterRole
    `ectobase-volume-provider` (core's central chart makes it: install that
    first), and two Leases by name: its provider Lease,
    `volume-pool.<pool>` in `provider-lease-namespace`, which tells central
    that the provider lives and assesses its hosts, and its leader
    election's. `TestRunWithTheChartsRBAC` shows they suffice: it runs the
    volumeprovider as the chart's ServiceAccount (impersonated, with its
    UID) against envtest and core's apiserver.
  - A Job registers each provider on its VolumePool after every install and
    upgrade (*Provider identity*).
  - Secrets: the volumeprovider reads one kind, the pull Secret a sourced
    Volume names (`spec.source.image.pullSecretRef`), in the Volume's
    namespace when its import starts. `volumeprovider.secretAccess` says
    where it may: `namespaces` (the default) in those listed in
    `volumeprovider.secretNamespaces`, through a RoleBinding each; `cluster`
    in every namespace (central's own Secrets too); `none` nowhere. The
    default lists no namespace, so it reads no Secret: a Volume with a
    pull Secret outside the list is not created; the volumeprovider retries
    it, logging the `forbidden` error, until its namespace is listed.
    Listing only the tenant namespaces that import from private registries
    keeps a compromised volumeprovider from reading every Secret of central.
    `volumePools[].cellCAs[]` names the CA of each cell whose hosts use the pool
    (*How a holder ends*): the cell's UID, and a Secret of
    `ectobase-providers` with the CA as `ca.crt`.
  - `volumeplugin` (off by default): on a cell's hosts, next to core's
    computelets, one Deployment per entry of `volumeplugin.hosts`, pinned to its
    node (`{name: <host>, node: <node name>}`, as in core's `cell.hosts`). Each
    mounts only its own Secret, `ectobase-volumeplugin-<host>` (`tls.crt`,
    `tls.key`): the certificate of that host's volume plugin, which the cell's CA
    issues (core's `docs/deployment.md`, *Release statements*). The Secret must
    exist before the pod starts. Its key can release the host's volumes to another
    writer: let nothing else read it. A renewed certificate needs no restart. A
    host is added or removed in the values; its state stays on its disk.
    The pod is privileged (mapping needs `CAP_SYS_ADMIN` and a writable
    `/sys/bus/rbd`), in the host network (krbd reaches the monitors and OSDs on
    the host's routes), with the host's `/dev`, `/sys`, `/run/ectobase` (the
    socket) and `volumeplugin.flags.state-dir` (the state, which must survive a
    reboot). A new host stages nothing until `state init` ran on it once (*A new
    host* below). Core's computelet finds its socket
    (`volumeplugin.flags.endpoint`) in its `--plugin-dir`,
    `/run/ectobase/plugins`; nothing else belongs in that directory.
  - Loading `rbd` and `dm_mod`: an init container (`files/load-modules.sh`) runs
    `modprobe` with the host's module tree (`volumeplugin.modulesPath`,
    default `/lib/modules`, read-only), unless `/sys/module/` has them.
    On NixOS `/lib/modules` is empty: set `modulesPath` to
    `/run/booted-system/kernel-modules/lib/modules` and `hostNixStore:
    true` (the tree is symlinks into `/nix/store`, mounted read-only in the
    init container only; its `sh` and `modprobe` are static copies in
    `/opt/ectobase/bin`, outside the store), or load them at boot
    (`boot.kernelModules = [ "rbd" "dm_mod" ]`) and set `volumeplugin.loadModules:
    false`, which drops the init container and its volumes.
  - Probes: exec probes run `<binary> probe --endpoint=<its socket>`.
    Readiness calls the ERI Identity Probe and wants it ready: the
    volumeprovider's does an OSD operation, which the server waits for at
    most 2 s before it answers not ready (one operation at a time; a stuck
    one is shared by the probes that follow, not repeated). Liveness
    (`--live`) calls GetInfo, which never reaches Ceph, so a slow or
    unreachable cluster makes the pod unready, not restarted. Every
    container has `resources` values (requests and a memory limit; the
    volumeprovider's limit covers its imports' `qemu-img`). The
    volumeprovider runs with `seccompProfile: RuntimeDefault`; the
    volumeplugin's says `Unconfined`, which privileged containers are anyway
    (and RuntimeDefault refuses the keyring calls a mapping makes).
  - Every flag is a `flags` value, at the binary's default.

## Provider identity

Central admits a VolumePool's facts (its status, its entries of each
Fence, its HostProviderStatus reports, its Volumes' `FenceIntegrity`
condition) only from the identity the pool registers: a ServiceAccount of
the namespace `ectobase-providers`, by name and UID, in the pool's
`spec.identityRef` (core's `docs/deployment.md`, *Provider identities*).
The provider never registers itself: whoever does runs outside
`ectobase-providers`, where central takes every ServiceAccount for a
provider's.

**With the chart** (its release in any other namespace): create the Secrets
of the pool's `ceph.conf` and keyring in `ectobase-providers` (core's
central chart makes the namespace), and install. After each install and
upgrade a Job per pool, `<release>-register-<volumePools[].name>`, runs
`ectobase-ceph-volumeprovider register`, which creates the VolumePool
(`flags.pool`) with the ServiceAccount
`<release>-volumeprovider-<volumePools[].name>` as its identity, or updates
the identity of the one there. It may write these VolumePools only and
never deletes one: the VolumePool is no resource of the release, so its UID,
which is the installation, stays through upgrades and an uninstall. Do not
use helm's `--wait` for the first install: helm runs the Job only once the
Deployments are ready, and the provider starts only once it is registered.

**Without it**, as an operator: create the ServiceAccount in
`ectobase-providers` (its token goes into the provider's `--kubeconfig`),
bind it core's ClusterRole `ectobase-volume-provider` and Roles on its two
Leases as the chart does, run `ectobase-ceph-volumeprovider register
--pool=<pool> --service-account=<name>`, and start the provider.

At startup the provider reads its VolumePool and asks central who it is (a
SelfSubjectReview), and exits with an error naming the cause while the pool
is missing, registers no identity, or registers another than the one it
runs as; its pod restarts until the Job is done. A recreated ServiceAccount
is another identity: register it again. Never delete and create a VolumePool
that has volumes: the new one is another installation.

kube-apiserver must forward the user's UID to central
(`--requestheader-uid-headers=X-Remote-Uid`), as core requires.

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

`ectobase-ceph-volumeprovider` acts as one cephx user (`--ceph-user`, keyring
`--ceph-keyring`). It creates and deletes the per-attachment and per-import
users, blocklists revoked clients, reads the monitors' session lists, breaks
a fenced or released client's image lock and purges deleted volumes' snapshots, so it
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
as such a user: `TestTheDocumentedProviderCapsSuffice`.) With several VolumePools on
one Ceph cluster, each provider also needs the fence record's object in the
claimed pool (*Fence obligations*). The first provider to start on a
cluster creates the cephx entity `client.ectobase-fence-record`, which
grants nothing: its caps claim the record's pool.

The keys it hands out:

| User | Caps |
|---|---|
| `client.ecto-<attachment>.<serial>` | `mon 'allow r'`; OSD: its image's objects only, from the authorized host's addresses only (README, *Security*); `r class-read` for a read-only publish, and for a migration target until its Promote |
| `client.ectoimport.<volume>.<attempt>` | the same, read-write, for one qcow2 import's `qemu-img`; revoked when the import attempt ends |

### Key types and the hosts' kernel

Ceph 20 (tentacle) makes `aes256k` keys (AES256-CTS-HMAC384-192, a
32-byte secret) unless told otherwise: a new cluster's monitors allow and
prefer `aes256k` only (`ceph mon dump`: `auth_allowed_ciphers`,
`auth_preferred_cipher`). The kernel client that maps the volumes (krbd)
can use an `aes256k` key from **Linux 7.0** on, and in the 6.18 series
from **6.18.66** (a backport); no other stable series has it (6.12 does
not, as of 6.12.122). An older kernel refuses the key as the volumeplugin
adds it to the keyring: `EINVAL`, and dmesg says `libceph: secret too big
32` (kernels before 6.12.75 or 6.18.16 answer `ENOTSUPP`). Stage is then
`FAILED_PRECONDITION`, saying so, and the Machine stays pending.

For such hosts, give the attachments' users `aes` keys:

1. Allow `aes` on the monitors, besides `aes256k`:

   ```
   ceph mon set auth_allowed_ciphers aes256k,aes
   ```

   While an insecure type (`aes`) is allowed, the monitors also allow
   creating keys of it (`mon_auth_allow_insecure_key` defaults to true,
   from their next health check, seconds later), and warn
   `AUTH_INSECURE_KEYS_ALLOWED` and `AUTH_INSECURE_KEYS_CREATABLE`, and
   `AUTH_INSECURE_CLIENT_KEY_TYPE` for the users with `aes` keys.
2. Set the volumeprovider's `--attachment-key-type=aes` (chart:
   `flags.attachment-key-type: aes`).

Leave `auth_preferred_cipher` and `auth_service_cipher` at `aes256k`: the
preferred cipher is only the type of new keys made without a type (the
provider's own, the imports' users, and every other client's keep
`aes256k`). A client's session keys follow its own key's type (the lower of
it and the service's: Ceph's `KeyServer::_build_session_auth_info`), and
the tickets the services' `aes256k` secrets seal are opaque to it. Linux
6.12 maps with an `aes` key against monitors that prefer `aes256k`
(`make test-vm-6.12`).

Until the monitors allow `aes`, AuthorizeHost is `PROVIDER_NOT_READY` with
Ceph's answer (`creating key with insecure key type ("aes") not allowed`,
or `... cannot be used for auth (auth_allowed_ciphers)`); core retries it.
Removing `aes` from the allowed ciphers later stops the `aes` keys from
authenticating. A credential that was issued keeps its key, whatever its
type: the flag applies to the users made after it is set (a new attachment
or binding). An attachment authorized before the flag keeps its `aes256k`
key, and its Stage keeps failing, until its user is deleted: `ceph auth rm
client.ecto-<attachment>.<serial>` (Stage's error names it), and the next
AuthorizeHost (core's resync) issues another credential with the configured
type, after it cut off whatever client the deleted user still had. The
provider never replaces a key on its own.

## Host bindings

`Publish` prepares an attachment: it checks the epoch, the volume and the
fence integrity, and answers a connection **without a credential**. No
cephx user of the attachment exists. Once the attachment's cell bound it to
a host, core calls `AuthorizeHost` with that binding (the host's name and
UID, its cell, the instance and its machine epoch, the `binding_revision`)
and the host's storage addresses, and the provider makes the user and
answers its name and key. Core repeats both calls at every resync; the same
binding gets the same credential, also from a restarted provider.

**One user per credential.** Users are numbered,
`client.ecto-<attachment>.<serial>`, and a name is never used twice: the
monitors give a client that renews its tickets the caps of the user of its
name, so a user made anew under an old name would let the old key's clients
live on.

**The addresses.** Each grant of the caps names `network <ip>/32` (or `/128`),
once per address, so the key works from the host's addresses only. Addresses
outside `--storage-cidr` (when set) are left out, and a host that reports
none is `PROVIDER_NOT_READY`: set core's `--storage-address` on every
computelet. When a host's addresses change, the next AuthorizeHost rescopes
the caps and the credential stays; its clients at an address that is gone
lose access. The provider must see the addresses the hosts connect from: a
NAT between the hosts and the OSDs breaks this.

**A newer binding** (`binding_revision`) takes the place of the earlier one
once the earlier host let go: the request carries its release statement (*How a
holder ends*). Without one that counts it is `RELEASE_REQUIRED`, and the earlier
binding stays the one on record, with its credential. Nobody is blocklisted for
it. Then, each step recorded in the volume's record before the next, so a provider
that dies anywhere goes on at the next call:
1. the newer binding is recorded: from here on a request for the earlier one
   is `STALE_BINDING_REVISION`, however late it arrives, also when the newer
   one is itself refused for now (an incident, a fence of its host, no
   address);
2. the earlier user is deleted;
3. the next serial is recorded, then its user made, then the credential
   recorded as issued, and only then answered.

A host incarnation (UID) that a newer binding replaced by another of the
same name in the same cell is refused for every attachment of the volume from
then on (`STALE_HOST_INCARNATION`).

| Refusal | Meaning, and what to do |
|---|---|
| `STALE_BINDING_REVISION`, `BINDING_REVISION_CONFLICT`, `STALE_HOST_INCARNATION` | another binding is recorded; core goes on with its current one |
| `RELEASE_REQUIRED` | an earlier holder, or the earlier binding's host, did not let go; the message says which and why its statement does not count. Unstage it there, or fence it |
| `RELEASE_UNSURE` | the earlier host let go, but writes may be missing: fence it, and recover |
| `HOST_NOT_AUTHORIZED` | an address of the host is under a host-wide fence: release it once the host is verified (*Releasing a fence*) |
| `PROVIDER_NOT_READY` | the user could not be made, or the host reports no storage address |
| `INTEGRITY_INCIDENT` | new access is refused (*Fence obligations*) |

While Ceph does not answer, a repeated AuthorizeHost is `Unavailable`:
core then keeps the authorization the host has. An outage of the provider or
of Ceph takes no authorization away.

**What the provider remembers of a credential's clients.** Each repeat
records the client instances (`ip:port/nonce`) that have a monitor session
as the user. A release statement must name them all, and a Fence blocklists them
all, also one that shows no sign of life by then: its host may be cut off, with
tickets that still work.

**The limit.** A client that had no session at any repeat, and has no
session, watch or lock at the Fence, is not seen. A kernel client
mapping a volume is: it keeps a session as long as it reaches the monitors.
A hand-written one with the key on the authorized host, that drops its
session between two repeats, keeps its tickets, from that host's addresses,
until they expire (at most the derived expiry). A lost host's Fence covers
it, as it fences the host's addresses.

**An incident revokes what is not used yet.** While new access to a volume
is refused, every audit (at most a minute apart, and at once when an
incident opens) revokes each credential for it that no client uses: a host
that was authorized and has not staged the volume yet has nothing to stage
with. A client in use runs on, for cutting it off would only add an outage;
the incident's resolution judges its writes. Once new access is allowed
again, the same binding gets another credential.

**Host readiness.** `AssessHosts` answers for every host within 10 s, from
one look at the cluster: `Ready` when a monitor quorum and the fence record
answer (`ProviderUnavailable` if not), unless one of the host's addresses is
under a host-wide fence (`OutstandingHostFence`). It checks the backend from
the provider, not the host's own path to it. Every host has the exclusion
guarantee, as a Fence can always cut a client off; the fence integrity is
the pool's, the same for every host, and open incidents of the pool are
listed with scope `Provider`. While the cluster is unreachable the last
known integrity is reported.

## ectobase-ceph-volumeprovider

One per VolumePool, next to central (leader election picks one active
instance).

| Flag | Default | Meaning |
|---|---|---|
| `--pool`, `--provisioner`, `--capacity` | required | as core's `ectobase-volumeprovider` |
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
| `--blocklist-duration` | `2h30m` | the least time an import's revoked `qemu-img` (librbd) stays on the OSD blocklist; the time itself is read from the cluster. Fence entries last until 2106 (*Fence obligations*) |
| `--fence-record-pool` | `--ceph-pool` | the pool of the Ceph cluster's one fence record, shared by every VolumePool's provider of the cluster; the first provider claims it, and one configured with another refuses to start (*Fence obligations*) |
| `--storage-cidr` | none (any) | a storage network of the hosts (repeatable): a lost host's addresses outside every one are logged and not fenced |
| `--fence-blocklists-hosts` | off | Fence also blocklists the whole IP (`ip:0/0`) of each fenced client, for every reason; a lost host's addresses from core are blocklisted without it (see *Fencing*) |
| `--fence-session-grace` | `10s` | how long Fence waits before it judges again a watcher or lock owner without a monitor session (*Fencing*) |
| `--purge-budget` | `20s` | how long one DeleteVolume purges before it answers `Unavailable` (*Deleting a volume*) |
| `--snapshot-reap-interval` | `10m` | how often every volume's snapshots are removed; negative: only at Publish, Unpublish and Fence (*Snapshots*) |
| `--import-min-throughput` | `1048576` | bytes per second a layer download must average over each window, else the attempt fails (retried); negative: no floor |
| `--import-throughput-window`, `--import-throughput-grace` | `1m`, `1m` | the window the floor is averaged over, and how long after the download's start it applies |
| `--attachment-key-type` | none (the monitors' `auth_preferred_cipher`) | the key type of the attachments' users, `aes` or `aes256k`: `aes` for hosts whose kernel cannot use `aes256k` keys (*Key types and the hosts' kernel*) |
| `--experimental-volume-writer-handoff` | off | let core migrate the pool's volumes live (advertises `eri.ectobase.dev/volume-writer-handoff`) on Ceph 20.2: experimental (*Live migration*) |
| `--handover-deadline` | `5s` | how long a live migration's target waits, with its guest paused, for the source's host to let go of a volume; then the source is fenced. It bounds the pause only: the target never writes before the source let go or is fenced (*Live migration*) |
| `--cell-ca` | none | the CA of a cell whose hosts use the pool, `<ComputeCell UID>=<PEM file>` (repeatable, once per cell; no two cells may share a CA). Without it no release statement of the cell's hosts counts, and their volumes leave them only by a Fence (*How a holder ends*). The file is read at every use |
| `--runtime-endpoint` | `unix:///run/ectobase/ceph-volume-runtime.sock` | the in-process VolumeRuntime's socket, mode 0600 |
| `--lock-timeout` | `30s` | how long a call waits for a volume's record lock |
| `--cells-config` | none | file with the cells the provider serves directly (*Cells and delegation*) |
| `--enable-delegation` | off | advertise delegation (`eri.ectobase.dev/delegation`): central may give a cell a range of a volume's epochs (*Cells and delegation*) |
| `--fence-obligation-limit` | `1000` | how many fence obligations may be outstanding for one cell before it gets no new authority (*A cell's limit*) |

The other core flags (`--kubeconfig`, `--pool-labels`, `--reachable-from`,
`--resync-interval`, `--call-timeout`, `--leader-elect`,
`--leader-election-namespace`, `--provider-lease-namespace`,
`--metrics-bind-address`) keep core's meaning; `--provider-lease-namespace`
is core's controller manager's; `--leader-election-namespace` defaults to `ectobase-providers`,
the namespace the provider runs in. `--kubeconfig` (or the in-cluster
config) must authenticate as the identity the VolumePool registers
(*Provider identity*). Every VolumeClass whose provisioner equals `--provisioner` is
served; class parameters are ignored.

### Cells and delegation

With `--cells-config` the provider serves the grants and Fences of the listed
cells from each cell's own API, besides central's. It then starts, and goes on,
while central is unreachable; it checks its registration there again every 30 s
and logs what is wrong. Without cells it still ends when that check fails. Ceph
must be reachable at the start in both cases.

`--enable-delegation` is the one switch for delegation. Off, `Delegate` is
`Unimplemented` and core delegates no volume of the pool. The rules of a
delegation, whose call it is and up to which epoch, are judged on the volume's
record in Ceph, under its lock, before the call has any effect.

**Turning it off, or going back.** End every delegation first: central releases
each base grant, or fences its whole range. A provider with the switch off
still keeps the delegations on record, but core sends it no cell's call any
more, so the cells can neither recover nor release. A version of the provider
without delegation refuses every call for a volume that was ever delegated: its
record has a format that version does not read. Never roll back while a
delegation exists.

**What a cell is told.** A cell's call gets the reason of a refusal, but not the
text of a Ceph error or of an incident, which may name other cells' volumes and
clients. That text is in the provider's log (`a cell's call failed`).

**Several providers for one pool,** one per cell for instance, may run at once:
they share the volumes' records and the cluster's fence record, and every
decision is a conditional write there. All of them run as the pool's one
registered identity (*Provider identity*; the chart's `serviceAccount` of a
`volumePools` entry), as central accepts no other. Which process a call comes
from therefore decides nothing: a cell's rights are its delegation, on the
volume's record. Give each its own `--state-dir` (a start
removes what it finds of interrupted imports in it), the same
`--fence-record-pool`, `--storage-cidr` and `--fence-obligation-limit`.

Requirements:
- **qemu-img with rbd**, and util-linux **`prlimit`**: every `qemu-img` runs
  under CPU-time and address-space limits, without core dumps, with `PATH`
  as its only environment, as its import's own cephx user, and with SIGKILL
  as its parent-death signal, armed from a thread kept for its lifetime
  (the signal follows the thread that forked the child). It never sees the provider's keyring. Running
  the volumeprovider (or `qemu-img` through a wrapper `--qemu-img`) under a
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
which core's volumeprovider sends on every poll. Credentials are never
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

## ectobase-ceph-volumeplugin

One per host, next to core's computelet, which finds its `--endpoint` in
its `--plugin-dir`. It maps each staged volume with kernel RBD (krbd), as
the cephx user of the credential the host was given, and hands the
hypervisor the block device (`VolumeDevice.block_path`):
`/dev/mapper/ectobase-<attachment>`, a device-mapper device over the mapping
`/dev/rbd<N>`; for a read-only volume `/dev/rbd<N>` itself. The dm device is what
lets the plugin wait for the volume's last request (*How a holder ends*) and swap
the mapping under a migrated guest (*Live migration*).

| Flag | Default | Meaning |
|---|---|---|
| `--endpoint` | `unix:///run/ectobase/plugins/ceph-volume-plugin.sock` | the VolumePlugin socket, mode 0600 |
| `--state-dir` | `/var/lib/ectobase/ceph-volumeplugin` | node state (`node.json`), which must survive a reboot: a directory in memory is refused. One plugin at a time: a second one waits for the first one's end |
| `--cert-file`, `--key-file` | none | the certificate of this host's volume plugin and its key (PEM), which sign its release statements; read at every use. Without them volumes leave the host only by a Fence |
| `--device-group` | none | group that may open the staged devices (mode 0660); none: root's, 0600 |
| `--map-timeout` | `30s` | how long a mapping may take: the kernel client's `mount_timeout` (whole seconds; the add to `add_single_major` fails after it when no monitor answers) and the wait for `/dev/rbd<N>` |
| `--log-level` | `info` | `debug`, `info`, `warn` or `error` |

Requirements:
- **root and the `rbd` module.** Mapping needs `CAP_SYS_ADMIN`; load `rbd`
  at boot (the example unit's `ExecStartPre`). The agent parses nothing a
  guest sends.
- **`/dev`: preferably the host's devtmpfs**, where the kernel makes
  `/dev/rbd<N>` as it maps (the chart mounts the host's `/dev`). In a
  container whose `/dev` is a tmpfs (a kind node's, which the chart's
  hostPath then is) the node never appears: if it is not there once the
  kernel has mapped, the agent makes it from `/sys/bus/rbd/devices/<N>/major`
  and `minor` (mode 0600, then `--device-group`'s 0660) and removes it
  after the unmap. Nodes made before a restart of the agent stay after
  their unmap; the next mapping of the same id uses them (rbd's single
  major: an id's major:minor does not change).
- **A kernel that can use the attachments' keys.** Ceph 20 makes
  `aes256k` keys, which krbd can use from Linux 7.0 and 6.18.66 on. On an
  older kernel Stage is `FAILED_PRECONDITION` (`the kernel cannot use the
  key`); give the attachments `aes` keys instead (*Key types and the
  hosts' kernel*).
- **msgr2.** The kernel client speaks msgr2 (`ms_mode=prefer-crc`) to the
  monitors' v2 addresses of the connection's `mon_host`; a cluster with
  v1-only monitors is refused per Stage with `InvalidArgument`.
- **Image features.** rbdruntime creates images with `layering`,
  `exclusive-lock`, `object-map`, `fast-diff` and `deep-flatten`, all of
  which krbd maps. An image with a feature the kernel lacks (journaling)
  is refused per Stage with `FAILED_PRECONDITION`.
- **One kernel client per attachment** (`noshare`): a Fence of one
  attachment's user never cuts off another's I/O.
- **The key** reaches the kernel through the keyring of the agent thread
  that writes the mapping (a `ceph` key named in the mapping's options,
  the goroutine locked to its OS thread), and is invalidated as soon as
  that write returns, with a 5 s timeout as a backstop: no file, command
  line or `config_info` holds it.
- **Device access.** The hypervisor opens the device as root, or in
  `--device-group`. The agent sets the group and mode right after the map
  (and on adopting a mapping); they survive `udevadm settle` and the change
  event of a close after a write (verified). Belt and braces, a udev rule
  can set them too, matching an ectobase mapping by its `config_info`
  ([deploy/udev](../deploy/udev/60-ectobase-rbd.rules), `GROUP` set to
  the `--device-group`; only with one):

  ```
  ACTION=="add|change", SUBSYSTEM=="block", KERNEL=="rbd[0-9]*", ENV{DEVTYPE}=="disk", ATTRS{config_info}=="* name=ecto-*", GROUP="kvm", MODE="0660"
  ```
- **Reboot.** The mappings go, the state directory stays. The plugin notices by
  the kernel's boot id, and says from then on of each volume that was mapped
  read-write that writes may be missing (`UNSURE`, not settled). Core
  recovers such a volume with a Fence.
- **A new host.** A plugin that starts without its state stages nothing
  (`FailedPrecondition`), is not ready, and signs `UNSURE`, not settled and without a
  reason, for whatever it is asked to let go of: a state directory that was
  deleted, replaced or not mounted looks the same as a new one. One that it cannot
  read ends the plugin at its start. Say once per host, when it is set up, that it is new:

  ```
  kubectl -n <namespace> exec deploy/<release>-volumeplugin-<host> -- ectobase-ceph-volumeplugin state init
  ```

  (or run `ectobase-ceph-volumeplugin state init` on the host; `--state-dir` as the
  plugin's). A running plugin needs no restart, and becomes ready. Never put it
  in a start script: it would say the same after a loss.

  **After a loss** look for the old directory first, a wrong mount for example:
  with it back, restart the plugin. Else take the host out of service, end every
  attachment it had (each needs a `Fence`), and only then run `state init`. It
  refuses while an attachment is still mapped; it cannot see one that was unmapped
  or that a reboot took. An older copy of the state is worse than none: the plugin
  takes it for complete.
- **The state grows** by a few hundred bytes for each attachment ever staged on
  the host, and is written anew at every Stage, Promote and Unstage: nothing
  prunes it yet.

Restart: a restarted agent re-adopts each staging's mapping, found in
sysfs by pool, namespace, image, the client name of its `config_info`
(`ecto-<attachment>.<serial>`) and its `ro` option. A staging persisted as pending
(with its key's digest, before the map), whose mapping may or may not
exist, is completed by the next Stage (adopting the mapping) and removed
by an Unstage. Only a mapping a staging records with the Stage's key is
adopted, and an adopted device gets `--device-group` and its mode as a new
one does. A mapping of the attachment's user that no staging records (its
key unknown: say, a Map that made it, then failed), of another image or
read-write where the staging is read-only, is unmapped and made again by
the next Stage, `CONFLICT` while it is open. A mapping without a staging is
logged and left alone until a Stage or an Unstage for its attachment. A repeated Stage identical but
for its credential (an incident revoked the first, say) maps the volume
again as the new user when the device is not open, and is `CONFLICT` while
it is: a kernel client's key cannot change.

Unstage never unmaps by force: a device still open (the hypervisor has not
let go yet) is `Unavailable`, and the computelet retries. udev opens a new
device for a moment to probe it; the agent waits 3 s for that. What else Unstage
does: *How a holder ends*.

Locks: **every read-write mapping is exclusive** (krbd's `exclusive`
option): it takes the image's exclusive lock when it is made, and never
gives it up on request. A second read-write mapping of a mapped image, on
any host, fails at once (`EROFS`): Stage reports it as `CONFLICT`
(`another client holds the image's exclusive lock`) and does not try
again; the computelet retries after its resync interval. So a volume
moves to another host only once its mapping is gone (Unstage), or its holder is
fenced (the provider breaks its lock).
On one host, too, a volume has one read-write holder at a time: a newer
epoch's Stage of a volume an older one still maps read-write is
`CONFLICT` until the older is unstaged. The attachment's caps (`mon
'allow r'`) cannot blocklist, so a new mapping that finds a dead owner's
lock (its host lost, its watch expired) cannot break it, and fails, until
the provider's Fence blocklists the owner and breaks its lock. Core fences
a lost host's epoch before the next epoch runs. A release breaks a dead owner's
lock too, if the host says that this client is gone (*How a holder ends*).

## How a holder ends

A kernel client writes on after its cephx user is deleted, until its tickets
expire. So the end of a credential ends no writer, and an attachment that a host
had a credential for ends in one of two ways:

- **Released.** Its host's volume plugin lets go of the volume and says so in a
  **release statement**, signed with its certificate: which kernel clients it
  had, and whether every write the guest was told is done is in Ceph. `Unstage`
  answers it, core carries it to `Unpublish` (or, for another binding of the same
  attachment, to `AuthorizeHost`). The provider checks it, forgets the holder and
  deletes the users. Nothing is blocklisted, and nothing is left to release.
- **Fenced.** `Fence` cuts the clients off on the OSD blocklist (*Fencing*). Each
  entry stays until the host says that the client is gone, or an operator does.

`Unpublish`, `AuthorizeHost` and `Promote` blocklist nobody. While a holder
before them is neither released nor fenced they answer `RELEASE_REQUIRED`, and
nothing has changed.

**A migration target that never could write** needs no statement: `Unpublish`
records its release, deletes its user and answers OK. So a live migration whose
target's host is lost can be rolled back, and nobody fences the source for it. The
lost host may keep reading over a session it has, but its credential can change
nothing of the volume (README, *Security*). This holds until the first `Promote`
that is not refused before it widens the caps: from the moment it notes that on
record, the target counts as a writer (*Live migration*). A newer binding of a
target needs the statement as any other does.

**What a statement has to be.** Signed with a certificate of the CA of the
holder's cell (`--cell-ca`; core's `docs/deployment.md`, *Release statements*),
about exactly this attachment, epoch, host and binding, and it names every client
that the provider has on record: those with a monitor session at a repeated
`AuthorizeHost`, or right now. One that leaves out a client does not count. It
says how the writes ended:

| Outcome | Meaning |
|---|---|
| `FLUSHED` | every write the guest was told is done is in Ceph |
| `NEVER_STAGED` | the volume never was on this host |
| `UNSURE` | writes may be missing: a flush failed, Ceph had cut the client off, or the host went down |

`UNSURE` of a holder that is not fenced is `RELEASE_UNSURE`: only a Fence goes
on from there, so that central decides it as a recovery. The provider stores the
outcome with the attachment and answers it to core.

**A statement that comes after the Fence** (the host is back) releases the fence
obligations of this attachment for exactly the clients that it names, if it says
too that Ceph has answered all they had sent (`settled`). It is recorded in the
release history with the evidence `host-statement`. Not released by it: the
obligation of another attachment or volume on the same entry, one for a host's
address (`host/…`), and one for a client that the provider could not attribute
(`client/<gid>`). An operator releases those (*Releasing a fence*).

**A client the plugin cannot name.** The provider sees a client as soon as it has a
monitor session, the plugin once its mapping exists. A mapping that fails in between
(another client has the lock, say) has a client for some 50 ms, which may get on
record, and which no statement names. So the statement also says whether the host has
*any* client of the attachment left (`no_client_left`). The plugin reads that from the
kernel's mappings (`/sys/bus/rbd/devices`) and ceph clients
(`/sys/kernel/debug/ceph`), once it is on disk that it never stages the attachment
again, and with no map or unmap of it under way. The provider then needs no name for
the clients that had a monitor session of the attachment's user from an address of the
binding's host.

- It says nothing about writes. After a reboot no client is left either, and the
  statement is still `UNSURE` and not settled, which covers nobody.
- If debugfs is not mounted at `/sys/kernel/debug`, or a client in it has no name, the
  plugin logs `cannot tell whether a client of an ended attachment is left` and does not
  say it. A client without a name on record is then `RELEASE_REQUIRED` until a Fence,
  as is one that the provider saw at another address, or without a session.
- A client in user space with the attachment's key would not be on these lists. The
  key is only the plugin's, and root on the host is trusted.

**How the plugin lets go** (`Unstage` of a volume mapped read-write):
1. the device must be closed, else `Unavailable`;
2. it has the kernel ask Ceph for the image's header, and then reads one block. The
   header comes first, as the kernel answers a block that was never written by
   itself. `ESHUTDOWN` is Ceph's answer to a client on the blocklist, and to
   nobody else. The outcome is then `UNSURE` even if nothing was left to write.
   After any other error the device stays, and `Unstage` is `Unavailable`;
3. it notes on disk that the attachment has ended, and that the flush began;
4. it flushes the device;
5. it suspends the dm device, which waits for the answer to every request under
   way. That makes the statement settled;
6. it notes on disk how that went. From here on the answer is final, and a
   repeated `Unstage` gives it again;
7. it removes the dm device and unmaps, which gives the image's lock back;
8. it checks that the kernel has no client of the attachment left, and signs, with the
   certificate files as they are now.

| What happens | `Unstage` |
|---|---|
| Ceph does not answer | `Unavailable` after about 10 s, the device stays and runs. Goes on once Ceph answers |
| Ceph stops answering between the read and the flush, or during it | the same. The flush waits on in the kernel and has the device open; the next `Unstage` waits for that one, and keeps what it says |
| a process that had the volume open was killed while Ceph did not answer | its requests are still under way, and each keeps the device open: `Unavailable` until Ceph has answered the last one. A host whose link was down asks an OSD again only after a while: 4 to 69 s after the link came back, measured on Linux 6.18, all of it in the kernel's client |
| Ceph stops answering between the read and the unmap | `Unavailable` until the unmap is over, also after a restart of the plugin: the mapping is off the kernel's list by then, but its client lives. The host's other volumes do not wait |
| the plugin is killed while an unmap waits for Ceph | the same: the kernel ends the unmap, and the killed process stays until then. The statement rests on step 6, which was over before the unmap began. The image's lock may stay with the dead client (below) |
| a read fails, and the client is not blocklisted (a damaged object, caps that do not cover the host's address) | `Unavailable`, the device stays: its writes can still be flushed once the cause is gone |
| the client is blocklisted, and Ceph answers it | `UNSURE`, settled: Ceph answered every request with an error |
| the client was fenced, and has to authenticate again | the same: a Fence keeps the user for that (*Fencing*). Where its user is gone all the same (an incident, a deleted volume, an operator's release), the plugin cannot tell that from a cluster out of reach: `Unavailable` until the host reboots |
| the host rebooted with the volume mapped | `UNSURE`, not settled: what the guest had written last may never have left the host. This stays so if the volume is staged again. That fails first, though, as the image's lock is still the old client's (*Locks* above) |
| the plugin dies during the flush | `UNSURE`: the kernel reports a failed write once |
| the state directory was lost | `UNSURE`, not settled, for every attachment that the plugin has no record of, whether its device is still there or not (*A new host* below) |

A volume that is read-only, or a migration target before its `Promote`, had no
writes: it is `FLUSHED` in any case, also after a reboot.

**The lock of a client that is gone.** The kernel gives the image's lock back as it
unmaps. If the plugin was killed while that request waited for Ceph, the kernel gives
up on it, and the lock stays with a client that no longer exists: the volume's next
mapping would fail. So a release breaks the lock, if its owner is a client that the
statement names, or covers with `no_client_left`. It does so once the release is on
record and the attachment's user is deleted, and before it answers. It breaks exactly the lock that this
client had, and nobody is blocklisted for it. A release that is repeated after a crash
finishes it. The lock of any other client stays, and the provider logs `the image's
exclusive lock has an owner that the released host did not name`: the next mapping
fails until a Fence breaks it. A host may name a client that is not its own. So no
lock is broken while another attachment of the volume may write, nor one whose owner
is on record for an attachment that is not released; the provider logs that too.

## Live migration (experimental)

A live migration has a volume on two hosts: the source runs the guest,
the target receives it. The image's exclusive lock alone excludes nothing (two
read-write mappings that are not exclusive hand it back and forth on every
write), so the provider decides who may write: at most one client at any time,
and the source never again once the target may.

**Staged without write access.** `AuthorizeHost` of a read-write
`MIGRATION_TARGET` attachment makes its cephx user with **read-only
caps**. The target host's `Stage` maps the image **read-only** (which takes
no lock and registers no watch, so the source keeps its exclusive mapping)
and makes the dm device over it, `/dev/mapper/ectobase-<attachment>`, which the
hypervisor opens as it receives the guest. A write to it fails (the
mapping is read-only, and so are the caps). The agent holds the target's
key in the kernel's keyring (root's user keyring, a `ceph` key, which
cannot be read back) until the Promote: `PromoteRequest` carries no
credential, and the agent writes none to disk.

**In the pause of the guest,** in this order:
1. the source's `Unstage`: flushed, settled, unmapped, signed (*How a holder
   ends*);
2. the source's `Unpublish` with that statement: it is released. Its users are
   deleted after the target's `Promote`, as nobody needs to wait for it;
3. the provider's `Promote`: it checks the fence integrity, the target's host
   (`HOST_NOT_AUTHORIZED` under a host-wide fence) and last that no earlier holder
   is left (`RELEASE_REQUIRED`), notes on record that the target may write from
   now on, and widens its caps;
4. the target plugin's `Promote`: it maps the image read-write and `exclusive`
   with the held key, notes that, and swaps the dm device onto the new mapping
   (`load`, `suspend`, `resume`). The hypervisor's file descriptor never changes.
   Unmapping the read-only mapping and dropping the key come after its answer.

**A Promote that is refused after it widened the caps** (an incident, or a fence
of the target's host, recorded at that moment) makes them read-only again. But a
ticket that the target's client got in between stays good until it expires. So
the target counts as a writer from the moment before its caps are widened, for
good: only its host's statement, which names its client, or a Fence ends it, and
nobody else may write before.

**A crash** of the provider or of the plugin anywhere is finished by the same
call repeated. Before the source's `Unpublish` the migration can be given up: the
target is unpublished, and the source runs on. After its `Unstage` the source is
over, whatever happens to the target; the volume then goes on by a recovery.

**The node's checks.** The swap checks the kernel's state first (each mapping by
pool, namespace, image, client name, `ro` and `exclusive` from sysfs; the dm
device by name and UUID; its live and inactive tables): it resumes only onto a
table it verified to be the read-write mapping of the attachment's image.

**Enabling it.** `--experimental-volume-writer-handoff` advertises
`eri.ectobase.dev/volume-writer-handoff` (the VolumePool's
`writer-handoff` capability) when every daemon of the cluster runs Ceph
20.2 (logged at startup; otherwise not advertised, with a warning). Without
it core migrates no volume of the pool live. The hosts need `dm_mod` (the chart's
init container and the example unit load it) and `/dev/mapper/control`, also
without live migration, for every read-write volume; the agent makes
`/dev/mapper/ectobase-<attachment>` itself (no udev needed) and gives it
`--device-group`.

**Tested** by `make test-vm` (`test/endtoend/handover_test.go`; Ceph 20.2, Linux
6.18; the hosts are separate agents and kernel clients on one VM): a guest that
writes on is moved A→B→C→A, with the provider and the target's agent dying in the
middle; a migration given up; the target dying after its Promote. Every block the
guest wrote is on the image, and no blocklist entry, mapping, dm device or key is
left. `ECTOBASE_HANDOVER_TIMES=<n> make test-vm` measures the steps. Not tested:
a kernel per host, a real network partition, and Cloud Hypervisor.

**ExpandVolume of a volume mapped read-write is `CONFLICT`**: its exclusive owner
never gives the lock up, and Ceph grows an image only under it. Core retries after
its resync interval: the volume grows once its writer has unstaged it.

## Fencing

`Fence(volume, up_to)` raises the volume's watermark and, for every holder
at or below it:
- revokes its cephx user: blocklists the address of every monitor session
  of the user (the `sessions` of the monitors in quorum), takes the user's caps
  but for one (below), and blocklists any session opened in between. That alone
  ends none of its sessions: a client keeps its connections and its service tickets, which
  carry the caps from before. A ticket given after it has the new ones, also in
  exchange for an older ticket;
- blocklists every watcher of the image that is a fenced attachment's
  client, or has no monitor session left (a client cut off from the
  monitors, or dead), and the image's exclusive-lock owner under the same
  rule, and breaks that lock. A client without a session is judged again
  after `--fence-session-grace`, from the sessions read anew: a live holder
  between monitors during a failover has one again by then, and is spared
  unless it is fenced;
- waits for the OSD map that lists the entries.

Every entry is a **fence obligation**, listed until 2106 (*Fence
obligations*, below): Fence answers OK only once each is recorded and
listed until 2106-02-07T06:28:15Z, the latest expiry Ceph represents.

**The guarantee:** when Fence returns, every client of a fenced user that
has a monitor session, was seen with one (*Host bindings*), watches the
image or owns its lock is cut off: its I/O fails with `-108`. Fence waits until the
monitors have the entry in the OSD map, not until every OSD has that map. Each OSD
refuses the client once it does, and it does before it serves an operation of the
next holder, which carries that map's epoch or a later one. So from the next holder's
first operation on a piece of data, no write of a fenced client takes effect there.
An earlier one counts as from before the crash: a write that depends on another is
only sent once that one was acknowledged, so whoever sees the later one sees the
earlier one too. That a new client never gets an older map from another monitor is
read from Ceph's source (`src/mon/Paxos.cc`: an update ends the read leases), and not
tested with several monitors.

Whoever adds an operation that reads or freezes a whole image after a Fence (a
snapshot, a copy) must first make sure that every OSD of the image has that map. The
provider has none today.

The client stays cut off until its host says,
signed, that the client is gone (*How a holder ends*), or an
operator releases the obligation on evidence that it can no longer write:
not until a time, a restart of the provider, Unfence, an Unpublish without a
statement, or DeleteVolume.

**A fenced host can still log in.** Its user stays, so that a host that lost its
connections can log in again and be told that it is blocklisted; without the user
it hears nothing, and keeps the device until it reboots. The user may do two
things from the host's address: read the monitors' maps, as before (`mon 'allow
r'`), and ask for the size of its image (`get_size` on `rbd_header.<id>`). It
reads and writes no data, and cannot map, lock or watch the image. The caps never
exclude anybody: the entries do. The user is deleted before the first entry of its
attachment is removed, by the host's statement or by `fence release`, and with the
volume. It is deleted at once by an integrity incident, and by a Fence that comes
while another call may still be giving the user more caps (a `Promote` that never
finished, for example): the monitors would take that call's late command for a user
that exists.

**Fence is the only operation that blocklists a client,** besides an incident's
repair of an entry. Unpublish, a newer host binding, Promote and DeleteVolume
delete users and nothing else.

**A lost host**: for the Fence of a host it knows to be lost, whatever the
reason (`HostLost`, `CellLost`, or a `Manual` fence of such a host), core
sends the host's storage-network addresses in `host_addresses`, and Fence
first blocklists each (`ceph osd blocklist range add <ip>/32`, or `/128`), until 2106,
then waits for the OSD map.
**The guarantee:** when the Fence of a lost host returns, every Ceph client
at the host's storage addresses is cut off, whatever it holds, until the
obligation is released: also one with no monitor session, watch or lock at
the time (a partitioned client, which can come back with tickets that still
work), and every other volume's kernel clients on that host. The provider
defends itself against a wrong address list (a compromised or misconfigured
computelet writes its own Host's addresses); it skips, with an error in its
log (`not blocklisting a lost host's address`), and fences the rest (with
`host_exclusion_required`, below, the Fence then fails):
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

A repeated Fence records its obligation once (per volume, reason,
`up_to` and address). Each volume of the lost host has an obligation of its
own on its range, and so has each later Fence of it; the range goes with
the last one released.

**A returned lost host stays blocklisted** at its storage addresses until
its obligations are released: the volumes staged there fail to map. Core's
`--lost-host-quarantine` does not know this, and no longer needs to exceed
any blocklist duration: before a lost host takes work again, verify it
(*Releasing a fence*) and release its obligations.

**A lost host whose exclusion nobody vouched for** (`host_exclusion_required`,
which core sets for a lost host until an operator confirms its exclusion) needs
more than the addresses that happen to be known. Fence answers
`HOST_ADDRESSES_REQUIRED`, and core shows the Fence as `Failed`, unless every
address that a credential of a fenced holder was ever good from is blocklisted
until 2106 for this Fence. Everything else is done and durable by then: the
epochs are fenced, a delegation it ends has ended, the known clients and the
given addresses are blocklisted. Only the volume's next epoch waits. The message
names what is missing:
- an address that a credential was good from, and that the Fence did not name.
  The provider does not blocklist it by itself, as a healthy host may have it by
  now. An entry another fence already keeps on that address counts, and is then
  owed for this one too;
- an address of the Fence that the provider refused (the list above).

Not asked for are holders that could never write (never authorized, read-only, or
a migration target before its upgrade), and holders released before the Fence.

Until the Fence has succeeded, or was repeated without the requirement (below),
it is on record but not in effect: `Promote`, `AuthorizeHost` for a writer and the
`Unpublish` of the fenced attachment are `Unavailable`.

The way out is one of these:
- have core name the address, if the lost host still has it;
- verify that the host cannot write (powered off, rebooted, disconnected), and
  put the annotation `runtime.ectobase.dev/host-exclusion-confirmed` on the
  Fence, with the evidence as its value. Core then repeats the Fence without the
  requirement. An attachment that was bound to several addresses, one after the
  other, is asked for all of them, also one that a healthy host has by now: do
  not have that one fenced, use the annotation.

**In production**, give every computelet core's `--storage-address` for each
of its host's storage-network addresses: without it the computelet reports the
addresses it detects, `docker0` and shared VIPs included (core drops an
address another live host reports, and the provider those above). Set
`--storage-cidr` here to the storage networks, too.

**A Fence without addresses** is one of a host that is not known to be lost:
reasons `Migration`, `Terminated` and `BindingChanged`, and `Manual` unless
core knows the host to be lost. It cuts off the fenced holders' sessions,
watches and locks only, and the host's other volumes stay writable. **The
limit** there: a client of a fenced user with no monitor session that
neither watches nor locks the image (a hand-written client that dropped its
monitor session), and that no repeated AuthorizeHost saw (*Host
bindings*), is invisible to Fence. It keeps its open OSD connections,
and can open new ones while its tickets last; the ones it gets then are good for
no data.
`--fence-blocklists-hosts` blocklists the whole IP of every address Fence
blocklists (never the provider host's or a Ceph daemon's), for every
reason: every Ceph client on that host is cut off, the other volumes'
kernel clients there too. Otherwise fence the host at the network.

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

A watcher that is another live client's, even one of the provider's own
user, is never blocklisted by DeleteVolume; it is `IN_USE`.

### Fence obligations

**Why fence entries last until 2106.** A kernel client (krbd) has no
blocklist latch: once its OSD blocklist entry expires or is removed, a
fenced krbd client writes again, even after its user was deleted and while
another client holds the image's exclusive lock (librbd and rbd-nbd latch:
once blocklisted, they stay cut off). A partitioned or stalled host can
outlast any duration, and so can a stopped provider. Earlier versions of
the provider blocklisted for `ms_connection_idle_timeout + 2 ×
auth_service_ticket_ttl + 30 min` (2 h 45 min with Ceph's defaults), on
the assumption that a revoked client's sessions idle out and its tickets
expire by then. That holds for librbd, not for krbd: **the claim that a
fenced client stays cut off after its entry expires is withdrawn.** A fence
entry is now listed **until 2106 (2106-02-07T06:28:15Z, the latest expiry
Ceph represents), and is removed only on an operator's evidence.**

**How Ceph keeps an entry** (Ceph 20.2.4, `src/mon/OSDMonitor.cc`,
`src/include/utime.h`, `src/osd/OSDMap.cc`):
- `osd blocklist add <addr> <expire>` (and `osd blocklist range add`)
  lists the entry until the monitor's clock plus `expire` seconds. Without
  `expire` it is `mon_osd_blocklist_default_expire` (1 h); `0` is now.
  `expire` is a float of at least 0 with no upper bound; the sum saturates
  at the largest time a `utime_t` holds, whose seconds are a uint32:
  **2106-02-07T06:28:15Z**. The provider adds every fence entry for
  2³² − 1 seconds, so it is listed until then, whatever the date (a range
  likewise). The provider accepts only that expiry as a fence: an entry
  listed earlier, even decades ahead, was added by someone else and lapses.
- Adding an entry that is listed already keeps its first expiry (the OSD
  map inserts, never overwrites). A shorter entry therefore cannot be
  lengthened in place, and removing it to add it again would leave its
  client unfenced for an OSD map epoch. **The provider never removes an
  entry an obligation needs.** A shorter one stays in force until it
  lapses; the auditor looks again at its expiry and adds it until 2106
  then. Until it is, every call that needs it fails (`UNSUPPORTED`), so no
  replacement writer is admitted on it.
- Only three things drop an entry: its expiry passing (the leader
  monitor's tick, by its clock: a monitor clock set past 2106 would expire
  them all), `osd blocklist rm` (or `range rm`), and `osd blocklist clear`,
  which drops every entry. The OSDs never drop one themselves.

**The record is the Ceph cluster's.** The OSD blocklist is one per Ceph
cluster, so the obligations are recorded in one record per cluster, shared
by every VolumePool's provider on it: the object
`fence-obligations.<fsid>` in the namespace `_ectobase-system` of one pool,
under one lock. No provider can then remove an entry another pool's
provider still owes. The record is locked for milliseconds at a time: an
obligation is recorded first, then its entry is added without the lock, and
confirmed in the record once `osd blocklist ls` shows it. Only then does the
call answer OK. A provider that dies in between leaves the obligation in the
record, and the next audit of any provider finishes it; a release cut short is
finished the same way. The object `fence-obligations.<fsid>.entries` beside the
record holds only a lock, which keeps a release's removal and an add apart.
Which pool holds it is claimed once per cluster in the
monitors: the cephx entity `client.ectobase-fence-record`, whose only cap
(`mon 'allow command "ectobase-fence-record fsid=<fsid> pool-id=<id>"'`,
a command that does not exist) names the cluster's FSID and the pool's id.
`auth add` creates it with those caps, or accepts the same caps again, or
refuses others: the first provider to start claims its
`--fence-record-pool` (default: its `--ceph-pool`), and a provider
configured with another pool refuses to start, naming the claimed one.
Every record transaction checks the claim again under the record's lock.
So with several VolumePools on one cluster:
- give every pool's provider the same `--fence-record-pool` (the claimed
  pool; `ceph auth get client.ectobase-fence-record` shows its id, `ceph
  osd pool ls detail` its name);
- give each provider's user access to that pool's record object, besides
  its own pool: `osd 'profile rbd pool=<pool>, allow rwx
  pool=<record pool> namespace=_ectobase-system object_prefix
  fence-obligations'`;
- never delete `client.ectobase-fence-record`, nor the record's pool
  (renaming it is fine: the claim names its id, which Ceph never reuses,
  so a pool made again under the same name is not the record's, and every
  provider refuses it).

Each obligation is one entry owed for one fence of a volume's holder:
`attachment/<id>` (its sessions and its watch or lock), `client/<gid>` (a
watcher or lock owner without a session) or `host/<ip>` (a lost host's
address, or the host of a fenced client with `--fence-blocklists-hosts`),
with its pool, the reason and `up_to` epoch, and when. It has an
**immutable id** (`<seq>-<random>`, with `seq` the record's counter): a
repeated call with the same volume, holder, reason and `up_to` records it
once, and any other fence of the same entry records one of its own. An
entry goes only with its last obligation. The record survives the
providers' restarts, Unfence, Unpublish, DeleteVolume and the attachment's
and volume's deletion. A Fence that cannot
record an obligation, add its entry, or see it listed until 2106 fails with
the non-transient `UNSUPPORTED` (the record locked elsewhere, its claim
not this provider's, a monitor error, an entry listed to lapse), which
core reports as the Fence enforcer's `Failed` and retries after its
resync; recovery then stays `Fencing`, and the epoch is not reassigned.

**Incidents.** Nothing prevents a removal: anyone with `mon allow *` can
remove an entry, and a fenced krbd client still mapped writes again at
once. The provider can only detect it and report it. Every provider checks
every obligation's entry of the cluster against `osd blocklist ls` at
startup and every minute (and every Fence checks its own). An entry that
was listed until 2106 and is found missing, or listed to lapse, while an
obligation stands is a **data-integrity incident**: someone removed it
(`osd blocklist rm`, `clear`) or replaced it. A missing entry is added
again at once; a shorter one is left in force and added once it lapses
(above). The incident is recorded in the record with an id
(`incident-<seq>-<random>`) and reported:
- an error in the log, beginning `data-integrity incident <id>`;
- a `Warning` event with reason `FenceEntryLost` about the pool's
  VolumePool in central (namespace `default`);
- the counter `ectobase_ceph_fence_incidents_total{kind, reinstalled}`.

**The incident stays open after the entry is reinstalled.** Reinstalling
proves nothing about the time the entry was not in force: a fenced krbd
client may have written meanwhile, after the volume's next holder started.
While an incident that touches one of a pool's obligations is open, that
pool's **`FenceIntegrityHealthy` condition is `False`, reason
`FenceIncident`**: the gauge `ectobase_ceph_fence_integrity_healthy` is 0
(`ectobase_ceph_fence_open_incidents` counts them), a `Warning` event with
reason `FenceIntegrityUnhealthy` repeats after every audit, and `fence
incidents` shows it (exit status 3). It does not change the pool's
`Ready`: the reinstalled fence holds again.

**An incident has two parts, closed by two separate acts**, both naming
its id:
- the **fence acknowledgement** (`fence acknowledge`) confirms the
  exclusion is restored. It is refused until the incident's entry is
  verified listed until 2106 again (unless no obligation needs it any
  more). It closes the incident's fence part: the pool's
  `FenceIntegrityHealthy` turns `True` once every incident touching the
  pool is acknowledged;
- the **volume integrity resolution** (`volume resolve-integrity`), per
  volume, confirms that the volume's data was investigated and accepted.
  It is refused until the incident's fence is acknowledged (exclusion
  first, then the data), and for a volume the incident does not
  implicate.

**A fence acknowledgement never resolves a volume.** Every volume an
incident implicates stays **restricted** until it is resolved for that
incident: a `Publish`, an `AuthorizeHost` and a `Promote` of the volume are
refused with `INTEGRITY_INCIDENT` and the reason `VolumeIntegrityUnresolved` in the message, on
every host, whatever the pool's `FenceIntegrityHealthy` says. The pool's
other volumes stay usable once the fence part is acknowledged; the
volume's running workload, `Unpublish`, `DeleteVolume`, `Fence` and the
operator's verbs stay available. The restriction is in the record (shared
by the cluster's providers, it survives restarts), and the gauge
`ectobase_ceph_volume_integrity_unresolved` counts the restricted volumes;
it is not lowered by an acknowledgement.

Which volumes an incident implicates:

| Incident | Implicates |
|---|---|
| `missing`, `shortened` | the volumes of the entry's obligations when it was found (`fence incidents`, column `VOLUMES`): a client fenced for one of them may have written to it. A lost host's range shared by several volumes' obligations implicates each |
| `record-lost`, and a `missing` or `shortened` entry of an adopted obligation (holder `recovered`, no volume) | every volume of every pool of the cluster: the record that said which had a fenced client is gone. Each pool's provider lists its pool's volumes (their records) the first time it looks after the incident opened (`fence reestablish-record` lists its own pool at once; another pool's provider at its next audit, a minute at most, or its next `AuthorizeHost` or `Promote`, always before it grants anything). Until then every volume of that pool is restricted. A volume created after the record was lost was never published while it was lost, and is restricted only if it exists at that listing |

The procedure:

1. stop the workloads of the volumes the incident implicates (`fence
   incidents`, `volume integrity`), find out who removed the entry and
   when;
2. once the entry is listed until 2106 again (the audit reinstalls a
   missing one at once; a shorter one once it lapses), `fence acknowledge
   --incident=<id> --note='<how the exclusion was verified, by whom>'`.
   The pool's other volumes are usable again;
3. investigate each implicated volume's data (file system check,
   application checks, or restore) before trusting it;
4. `volume resolve-integrity --incident=<id> --volume=<volume>...
   --by='<who>' --note='<what was checked, the outcome>'`. The resolution
   is recorded with who, when and the note (`volume integrity` lists it),
   and new access to the volume is granted again (unless another incident
   still restricts it).

**A deleted volume's restriction is retired by the provider**, with the
disposition `Deleted` (not `Resolved`), once its RBD image is verified
permanently gone: it holds no data a fenced client could have written.
Only the restriction is retired: the incident, its fence acknowledgement
and every fence obligation of the volume stay as they are (an obligation
goes only with a release on evidence).
- **Permanent** means, in the volume's RADOS namespace of the pool: no
  object of the image is listed (`rbd_header.<id>`,
  `rbd_object_map.<id>*`, `rbd_data.<id>.*`; a snapshot's clone the OSDs
  have not trimmed yet keeps its data object listed), and the
  namespace's RBD trash holds no entry of it. While no volume of that id
  exists, no image at all may be left (no `rbd_header.`, `rbd_id.`,
  `rbd_object_map.` or `rbd_data.` object, an empty trash). The provider
  never moves an image to the trash; one found there is not gone. A
  delete cut short, a listing that fails or anything left: not retired.
- **When:** `DeleteVolume` records the deletion (pool, volume, image id)
  in the fence record before it purges, whenever an incident restricts
  the volume. The retirement is tried when the delete finishes, by every
  repeated `DeleteVolume` of the volume, and by every audit (a minute at
  most after a crash, or once the OSDs trimmed the clones), each under the
  volume's record lock, then the fence record's lock.
- **A volume made again with the same id** does not inherit a retired
  restriction. If the retirement was still pending when the volume was
  made again, the deleted image is verified gone by its recorded id, and
  only the incidents opened before the deletion are retired: one opened
  later may concern the new image, and stays until resolved.
- `volume integrity` shows the disposition `Deleted`, with the image ids,
  the recorded deletion's id and the check made.

Alert on both gauges. An entry found not yet listed until 2106 since its
first obligation (a Fence a crash cut short) is added without an incident.

**New access is refused while integrity does not hold.** `Publish`,
`AuthorizeHost` and `Promote` are refused with `INTEGRITY_INCIDENT` ("new
access refused") while an incident
touching the pool is open, while an entry an obligation of the pool owes
was lost and could not be reinstalled, or is listed shorter, and while the
record is lost (below), whatever central decided. The entry of another volume's
Fence that is still under way refuses nothing: that Fence has not answered yet.
`AuthorizeHost` and `Promote` check this right before they grant, against
`osd blocklist ls` (they reinstall a missing entry and open its incident, like
the audit), and read the record again before they answer. An incident, or a
host-wide fence on the address, that was recorded by then refuses the call, and
the user it made or the caps it widened are taken back; one recorded later is
after the grant. They hold no lock of the record meanwhile, so no cell's grant
waits for another's fences. The scope is the pool: every
volume of the pool is refused, not only those the incident names. The
same check refuses new access to a volume an
incident restricts (`VolumeIntegrityUnresolved`, above), independently:
after the fence acknowledgement the pool's scope is lifted, the volume's
is not. The two compose as an AND: new access needs the pool's
`FenceIntegrityHealthy` True and the volume unrestricted. Running
workloads are left alone, while credentials nobody uses yet are revoked
(*Host bindings*): a `Publish` or `AuthorizeHost` again (core does so on
every resync) is refused too, which clears the grant's authorization in
central and touches no mapping. `Unpublish`, `DeleteVolume`, `Fence` and the `fence`
verbs stay available.
(Central's VolumePool status carries no `FenceIntegrityHealthy` condition
yet: core's pool reporter owns its conditions. The record, the gauge and
the events are the condition until core's provider status reports it.)

**Imports** are not fenced: an import's `qemu-img` is librbd, which
latches, and the provider kills it. Its user's sessions are blocklisted
for the derived expiry above, at least `--blocklist-duration`, read from
the configuration database at most once a minute and logged at startup
and when it changes (`blocklist expiry`, with `expire`,
`ms_connection_idle_timeout`, `auth_service_ticket_ttl` and `floor`).

### A fenced host that cannot let go

A fenced host needs its cephx user to hear that it is excluded, if its client has to
log in again. The user is gone after an incident, and after a Fence that found an
unfinished `Promote` or `AuthorizeHost` of the attachment (*Fencing*). A client that
kept its connections still hears it. Of another the operator sees:

- the volume plugin of the host answers every `Unstage` of the attachment with
  `Unavailable`: `unstaging <attachment>: ... Ceph does not answer within 10s` (or an
  error of the read), while the host's other volumes work;
- `fence list` keeps the obligation `attachment/<attachment>`, as no statement comes;
- `ceph auth ls` has no `client.ecto-<attachment>.<n>`, and the provider logged
  `the fenced user is deleted, not kept`.

No data is at risk: the entry excludes the client as long as it stands, and the volume
may run on another host. Only the device on the old host is stuck. The plugin does not
remove it by force, as requests of it may still wait. Restart the host (a shutdown may
wait for the device: then reset it), check that it did restart, and release the
obligation with `--evidence=rebooted` (*Releasing a fence*). Do not make the user anew:
it would have another key than the host's.

### A cell's limit

Every obligation of every cell is in the cluster's one fence record, and an
entry on the OSD blocklist. Each change rewrites the record, each grant reads it,
and every OSD map carries the entries, so a cell with very many slows down all.
Each obligation therefore counts for a cell: the one whose attachment it
excludes (`fence list`, column `CELL`).

At `--fence-obligation-limit` outstanding obligations a cell gets no new
authority and adds none itself. Refused, with `PROVIDER_NOT_READY` and a message
that names the limit, are its new `Publish`, a `Delegate` for it, a newer host
binding of a credential in use, and its own `Fence`; a `Fence` whose addresses
would pass the limit is refused before it reaches it. What it has goes on, and
so do repeated calls. Its hosts are not Ready, with reason
`FenceObligationLimit`, in the reports the provider writes in the cell. Central's
own assessment of a host names no cell, so it cannot show that.

Whatever takes authority away never waits for the limit: every `Unpublish`, and
central's `Fence`, `Unfence` and release of a base grant. A cell can pass its
limit through central's Fences. Other cells are not affected, nor are Machines that
are not delegated.

The default is room for about three lost hosts with 100 volumes and two storage
addresses each. Measured on the test cluster (one OSD, local), by the number of
obligations in the record:

| Obligations | Record | One change of it, under its lock | The check of a grant |
|---|---|---|---|
| 0 | 67 B | 3 ms | 3 ms |
| 100 | 38 kB | 3 ms | 2 ms |
| 1,000 | 366 kB | 22 ms | 7 ms |
| 3,000 | 1.1 MB | 13 ms | 15 ms |
| 10,000 | 3.7 MB | 45 ms | 49 ms |

**Many at once cost about as much as one.** The monitors take about a second to
commit an entry, and commit what arrives together as one. The provider records
what waits in one change, adds the entries together, and holds no lock of the
record meanwhile. Measured on the same cluster, the slower of two runs, with
another provider process checking for a grant all the time:

| New obligations at once | All confirmed after | Longest grant check of the other process |
|---|---|---|
| 1 | 0.8 s | 0.13 s |
| 25 | 2.0 s | 0.04 s |
| 100 | 2.4 s | 0.12 s |
| 300 | 3.6 s | 0.27 s |

One more obligation on an entry that is listed already takes up to 50 ms. The
Fences of a lost host with 100 volumes and two addresses, sent at once, were done
after 3 s. A whole `AuthorizeHost` of the other process, which moved a binding to
a new user, mostly took 30 ms meanwhile, and 1.5 s once: it waits for no lock, but
for its own commits in the monitors, which commit the fences too.

Watch `ectobase_ceph_fence_obligations{cell="<UID>"}` against
`ectobase_ceph_fence_obligation_limit`. The count covers the whole Ceph cluster,
and every provider of it reports the same one. A Ready host's message has the
number, too: the cell's own, or the cluster's in central. The way out is to
release obligations on evidence (*Releasing a fence*), or to raise the limit
once it is clear why there are so many.

### A lost fence record

The provider writes the record before it claims its pool
(`client.ectobase-fence-record`), and only while no claim exists. So a
claimed cluster whose record object is missing, empty or unreadable (not
JSON, another format version, another cluster's FSID) **lost** it:
someone deleted or overwrote it, or its objects were lost. Every
obligation it held is unknown, and no entry it owed is audited or
reinstalled any more. The provider never reads it as an empty record and
never writes it anew, not even on a restart:
- `FenceIntegrityHealthy` is `False`, reason **`FenceRecordLost`**, for
  every pool of the cluster (the gauge is 0, a `FenceIntegrityUnhealthy`
  event and an error in the log follow every audit; `fence audit` and
  `fence incidents` print it and exit 3);
- every `Fence` fails (`UNSUPPORTED`): no obligation can be recorded. So does an
  `Unpublish` with a statement, as the record says whether there is an obligation
  to release;
- every new access (`Publish`, `AuthorizeHost`, `Promote`) is refused.

The condition lasts as long as the claim and the broken object do: it is
derived from them at every read, so it survives restarts. Re-establish the
record by hand:

1. Stop scheduling onto the cluster's pools (central already refuses
   placements needing a pool whose integrity is not True). Leave running
   workloads alone.
2. Find out what happened to the object (`rados -p <record pool> -N
   _ectobase-system stat fence-obligations.<fsid>`; the monitors' and
   OSDs' logs). If a copy of it from before the loss exists, compare it
   with the blocklist afterwards: entries it names that the blocklist no
   longer lists were not enforced.
3. Check the fences central still needs: for every Host that is `Lost`
   and every recovery or migration in progress (fenced, not yet released),
   verify that its clients cannot write (the host is off or fenced at the
   power or network, or its devices unmapped). Fence a host physically
   when in doubt: a fence whose entry is not listed is not enforced, and
   the lost record cannot tell which they were.
4. `fence reestablish-record --note='<what was lost, what was verified, by
   whom>'`. It is refused while the record is valid. It copies the lost
   object's bytes, if any, to `fence-obligations.<fsid>.lost-<time>`,
   writes a new record that adopts every OSD blocklist entry listed until
   2106 (only the provider adds those) as an obligation of holder
   `recovered` (no volume, any pool), and opens a `record-lost` incident
   that touches every pool. `FenceIntegrityHealthy` is then `False`,
   reason `FenceIncident`, and new access stays refused.
5. Once every fenced client is verified cut off (step 3), `fence
   acknowledge --incident=<the record-lost incident> --note='...'`. The
   pools' new access resumes, except for the volumes the incident
   implicates: every volume of the cluster's pools (*Incidents*, above).
6. Check the data of each volume (those recovered or migrated while a
   fence may have lapsed first), and resolve each, with the provider
   flags of its own pool: `volume resolve-integrity --incident=<the
   record-lost incident> --volume=<volume>... --by=... --note=...`.
   `volume integrity` lists the volumes left.
7. Release the adopted obligations only on evidence, like any other
   (`rebooted` or `physically-fenced`: they name no attachment).

Never delete or rewrite the record object, nor `client.ectobase-fence-record`
(a provider that starts without the claim writes a record anew: deleting
both the claim and the record hides the loss).

### Releasing a fence

An obligation is released only on evidence that its fenced client can no longer
write. For the clients of an attachment that its host names in a settled release
statement the provider does it by itself, as soon as the statement comes (*How a
holder ends*; the release history has it as `host-statement`). All others are an
operator's: a host's address, a client that could not be attributed, and a host
that rebooted, whose statement cannot be settled.

| Evidence | Releases? |
|---|---|
| the attachment's cephx user deleted, or without its caps | no |
| the old Host object deleted | no |
| the Host's Lease expired | no |
| the blocklist duration elapsed | no |
| the Host Ready again | no |
| the host's settled release statement | yes, by the provider: that attachment's, for the clients it names |
| `unmapped`: the old attachment's device verified unmapped on its host, and none of its operations outstanding | yes (an `attachment/` obligation only) |
| `rebooted`: a verified reboot that eliminated the old kernel client | yes |
| `physically-fenced`: the host fenced independently (power, network), with a controlled restart | yes |

```
ectobase-ceph-volumeprovider fence list --ceph-keyring=... --ceph-pool=... [--ceph-user=ectobase] [--fence-record-pool=...]
ectobase-ceph-volumeprovider fence release --ceph-keyring=... --ceph-pool=... \
  --obligation=<id>... --as-of=<seq> \
  --evidence=unmapped|rebooted|physically-fenced --note='<what was verified, by whom>'
ectobase-ceph-volumeprovider fence audit --ceph-keyring=... --ceph-pool=...
ectobase-ceph-volumeprovider fence incidents --ceph-keyring=... --ceph-pool=...
ectobase-ceph-volumeprovider fence acknowledge --ceph-keyring=... --ceph-pool=... \
  --incident=<id>... --note='<how the exclusion was verified, by whom>'
ectobase-ceph-volumeprovider volume integrity --ceph-keyring=... --ceph-pool=...
ectobase-ceph-volumeprovider volume resolve-integrity --ceph-keyring=... --ceph-pool=... \
  --incident=<id> --volume=<volume>... --by='<who>' --note='<what was checked>'
ectobase-ceph-volumeprovider fence reestablish-record --ceph-keyring=... --ceph-pool=... \
  --note='<what was lost, what was verified, by whom>'
```

`fence list` prints the record's seq (`as of N`), then every obligation of
the cluster: id, pool, volume, the UID of the cell it counts for, holder, reason, `up_to`, since, its entry,
the entry's expiry as Ceph lists it, whether it is installed, the other
obligations on the same entry, and its open incidents. `fence release`
names obligations by id, and the seq it listed them at. **It is
conditional**: it is refused when a named id is not standing, and when an
entry of a named obligation gained an obligation after `--as-of` that it
does not name, for the evidence predates that newer fence: list again,
verify that fence too, and name it, or leave the entry. Evidence gathered
about an older fence can therefore never release a newer one. The release
removes every entry no other obligation needs, and prints what it
released, removed and kept. It also refuses an unknown evidence, a missing
note, `unmapped` for a host or unattributed client, and an `attachment/`
obligation of another pool than `--ceph-pool`: it deletes the attachment's user
first, so that nobody logs in with it once the entry is gone. It records each
release with its evidence, seq and note (the last 100). `fence audit` runs the incident check once, and exits 3 when an
incident is open. Run them with a provider's user and keyring (in its pod:
`kubectl exec`); every pool's provider sees the same record.

Never remove a fence entry with `ceph osd blocklist rm` (or `clear`): the
provider reinstalls it and opens an incident. An operator who must readmit
a host's address urgently releases its obligations instead.

### Cutover from a provider whose fences expired

Nothing is in production, so there is no migration: the fixed provider is
a hard cutover, per Ceph cluster. The entries an earlier provider added
are not obligations, expire (at most 2 h 45 min with Ceph's defaults) and
cannot be lengthened in place, so a client they fence writes again when
they lapse. Before the fixed provider runs on a cluster:

1. Stop every earlier provider of the cluster (every VolumePool), so that
   nothing adds or removes entries.
2. List the entries: `ceph osd blocklist ls`. Every entry with an expiry
   before 2106 at a client address, `ip:0/0` or a `/32` or `/128` range
   may be an earlier provider's fence (Ceph's own daemons add some too:
   the mgr's, after a failover).
3. For each such entry whose fenced client might still write, either
   - establish evidence that it cannot (*Releasing a fence*: the device
     unmapped, the host rebooted or fenced physically); the entry may then
     lapse; or
   - stop the replacement writer of the volume it fenced (the workload now
     holding it) before the entry lapses, and keep it stopped until the
     evidence above exists. Do not remove and add the entry again while
     that writer runs: the client is unfenced in between.
4. Verify: no entry from step 3 is left whose client lacks evidence while
   its volume's replacement writer runs.
5. Deploy the fixed provider on every pool of the cluster at once, all
   with the same `--fence-record-pool`, and the caps above. Its first
   start claims the record's pool (`client.ectobase-fence-record`).
