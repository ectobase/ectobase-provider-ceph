# ectobase-provider-ceph

Ceph RBD storage for [ectobase](../ectobase):

- **`pkg/rbdruntime`**, an ERI **VolumeRuntime** backend: creates RBD volumes,
  imports them from an [OCI disk artifact](../ectobase/docs/oci-disk-artifact.md)
  (raw or qcow2, optionally gzip or zstd), expands, deletes, publishes a cephx
  user per attachment and host binding, promotes and fences.
- **`pkg/krbdplugin`**, an ERI **VolumePlugin**: stages a published volume on a host
  as a kernel RBD (krbd) block device under a device-mapper device, mapped as the
  attachment's own cephx user, for cloud-hypervisor (`block_path`).
- **`cmd/ectobase-ceph-volumeprovider`**: core's volumeprovider with the
  rbdruntime in-process. **`cmd/ectobase-ceph-volumeplugin`**: the host agent;
  core's computelet finds its socket in its `--plugin-dir`
  (`/run/ectobase/plugins/ceph-volume-plugin.sock`).

Both pass core's ERI conformance suites against a real Ceph cluster.

## Layout on Ceph

- One RADOS pool per VolumePool (`--ceph-pool`), with the rbd application.
  Give it a quota (`ceph osd pool set-quota`): see *Security* below.
- One RBD namespace per Volume, named by its id, holding the image `disk`.
- The volume's record (first size, source, import state, attachments, their
  host bindings, ERI epoch tracker) is the RADOS object `volume.<id>` in the provider's own
  namespace `_ectobase-system` of the pool, as JSON, changed only under its
  `cls_lock`. No attachment's key reaches it; no volume id can name that
  namespace.
- One cephx user per attachment that is authorized on a host,
  `client.ecto-<attachment>.<serial>`, whose caps cover the objects of its
  volume's image and nothing else, from that host's addresses (below), and,
  during a qcow2 import, one per import attempt,
  `client.ectoimport.<volume>.<attempt>`, with the same caps, for
  `qemu-img`.

## Security

A tenant's attachment key reaches a host's kernel: the staging's krbd
client keeps it, so a compromised host has it. So there is no key until the
attachment's cell bound it to a host: `Publish` prepares the attachment and
gives no access, and `AuthorizeHost` issues the credential (the user's name
and key) for exactly that host incarnation and binding. A newer binding gets
another user, and only once the earlier host let go of the volume and said so,
signed; an incident revokes every credential nobody uses yet
([docs/operations.md](docs/operations.md), *Host bindings*). The key is
scoped to one image, and to the host's storage addresses:

```
mon 'allow r'
osd 'allow pool=<pool> namespace="" object_prefix rbd_info class rbd metadata_list,
     allow r class-read pool=<pool> namespace=<volume> object_prefix rbd_directory,
     allow r class-read pool=<pool> namespace=<volume> object_prefix rbd_id.disk,
     allow rwx pool=<pool> namespace=<volume> object_prefix rbd_header.<image id>,
     allow rwx pool=<pool> namespace=<volume> object_prefix rbd_data.<image id>.,
     allow rwx pool=<pool> namespace=<volume> object_prefix rbd_object_map.<image id>'
```

(each grant once per address of the host, with `network <ip>/32` or `/128`; `r class-read` instead of `rwx` for a read-only publish and for a migration
target until its Promote.) An address is no identity: a host made anew at
the same address passes the check, so what stops it from using the earlier
host's key is that the key was never given to it and is revoked by the
binding that names the new incarnation. It opens, reads, writes and
watches its image; it cannot create images, raw objects of other names,
reach the record, another volume, or any monitor command that changes the
cluster (no `osd blocklist`: `profile rbd` would let it blocklist any
address, `IP:0/0` too). Every read-write mapping is exclusive: a second
one fails until the first is unmapped or fenced, and a live migration's target
gets write access at its Promote, after the source let go (docs/operations.md,
*Live migration*); a client that finds a dead owner's lock cannot
blocklist it (its map fails until the provider's Fence blocklists the
owner and breaks the lock).

What the caps cannot refuse, and what bounds it:
- **Snapshots.** The monitors allow unmanaged-snap operations to any client
  with a write grant on the pool, and the header is writable (watch, lock).
  A tenant can snapshot its own image, and each snapshot pins data in the
  pool every volume shares. ectobase makes no snapshots, so the provider
  removes every snapshot of a volume's image at each Publish, Unpublish and
  Fence, and of every volume every `--snapshot-reap-interval` (10 min); its
  log names the volume. A tenant can still allocate snapshot ids its header
  does not name and write clones under them: only the pool's quota bounds
  those, until DeleteVolume. Snapshot ids are pool-wide (an id a header
  names is removed whoever made it), so the pool must hold ectobase volumes
  only. Ceph has no per-namespace quota: to keep one tenant's snapshots and
  objects from filling the pool for the others, give each tenant class (or
  large tenant) a VolumePool, and so a pool and a quota, of its own.
- **Data objects past the image's end** (`rbd_data.<id>.<any>`): bounded by
  the pool's quota; DeleteVolume removes every object of the namespace.
- **The image's size and features** (the header is the tenant's to write):
  a tenant can disable the object map and grow its image far past its
  volume's size. The provider never relies on either: DeleteVolume lists and
  removes the objects that exist (never librbd's removal, which visits every
  object the size allows), and ExpandVolume sets a size a holder grew past
  in the header instead of shrinking with librbd. Publish and the periodic
  reaper log an image whose size or features differ from its record; they
  correct neither (re-enabling the object map would rebuild it, visiting
  every object).

**DeleteVolume** revokes every key of the volume and marks it `DELETING`
under the record's lock, then purges without it: the namespace's objects,
listed, then each header's snapshot ids, removed from the pool a batch at a
time (the monitors fold a batch into one OSD map; librbd waited for one per
snapshot, a second each). A call purges for at most `--purge-budget`
(20 s), or three quarters of its deadline, then answers `Unavailable`; the
next call goes on. A `DELETING` volume can be neither published nor
created again until the delete succeeded.

**A holder ends by its host's word or by a Fence.** Deleting a user ends no
session: a client keeps its connections and the service tickets it holds, which
carry its caps. So Unpublish and a newer binding need the statement of the host's
volume plugin, signed with a certificate of the cell's CA, that it let go of the
volume; then they delete the user, and blocklist nobody
([docs/operations.md](docs/operations.md), *How a holder ends*). **Fence** needs
nobody's word: it blocklists the address of every
monitor session of the user, takes the user's caps, and blocklists any session
opened in between. A fenced host can still log in: its user stays, good for no
data, so that the host can learn that it is excluded, until the exclusion ends. The
sessions are those of the monitors in quorum: a monitor down fails no
revocation (a monitor still counted in quorum that does not answer is asked
again until it answers or leaves the quorum, for at most a minute). Fence
also blocklists every watcher of the image that is a fenced attachment's
or has no monitor session left, the image's lock owner under the same
rule, whose lock it breaks, and every client that a repeated AuthorizeHost
(core sends one at every resync) ever saw with a session of the user. A watcher or lock owner without a session is
judged again after `--fence-session-grace` (10 s): a live holder between
monitors (a failover) has one again by then, and is spared unless fenced. What this guarantees: every client of the
fenced user that has a monitor session, was seen with one, watches the
image or owns its lock is cut off when Fence returns (each OSD applies the blocklist with the
OSD map the next holder's operations carry). **A lost host** (a Fence
for any reason, `Manual` too, that carries the host's storage addresses in
`host_addresses`: core knows the host to be lost): Fence also blocklists each address (`ceph osd
blocklist range add`, as a `/32` or `/128`), so every Ceph client at the
host's storage addresses is cut off, also one with no monitor session,
watch or lock at the time (a partitioned client whose tickets still work),
and the other volumes' kernel clients there. Only single addresses are fenced: a
plain IP, or a `/32` or `/128`; a wider range, an address outside
`--storage-cidr` (when set), any address of the provider's host (every
interface) and any address of a monitor, mgr or OSD (`mon dump`, `mgr
dump`, `osd dump`) are refused with a logged error, as is an address Ceph
itself refuses (`EINVAL`), and the rest is fenced. In production, set
core's `--storage-address` on every computelet. A Fence that core marks
`host_exclusion_required` (a lost host nobody vouched for) is refused with
`HOST_ADDRESSES_REQUIRED` until every address a fenced credential was ever good
from is blocklisted.
**A Fence without addresses** (`Migration`, `Terminated`, `BindingChanged`,
and `Manual` of a host not known to be lost) cuts off the
fenced holders' sessions, watches and locks only: a client with none of
these that no repeated AuthorizeHost saw either (a hand-written client that
dropped its monitor session within seconds and neither watches nor locks
the image) is invisible to it, and keeps its open OSD
connections and its tickets; `--fence-blocklists-hosts` blocklists the
whole IP of every fenced client (never the provider host's or a Ceph
daemon's) for every reason, or fence at the network.
**Fence entries last until 2106.** A krbd client has no blocklist latch:
once its entry expires or is removed, a fenced krbd client writes again,
even after its user was deleted and while another client holds the image's
lock. So every entry Fence adds is a fence obligation with an immutable id,
recorded before it is added in the Ceph cluster's one fence record (shared
by every VolumePool's provider on the cluster, as the blocklist is), added
until 2106-02-07T06:28:15Z (the latest expiry Ceph represents) and checked
listed so before Fence answers; a Fence that cannot do so fails. The
provider never removes an entry an obligation needs, not even to lengthen
a shorter one (that would unfence its client for an OSD map epoch). An obligation
ends when the client's host says, signed, that the client is gone and Ceph has
answered all it had sent, or when an
operator releases it by id on evidence that
the client can no longer write (the device unmapped, the host rebooted or
fenced physically): `ectobase-ceph-volumeprovider fence release`, refused
when the entry gained a newer obligation since the operator listed it.
Unfence, Unpublish, DeleteVolume, a restart, a deleted user or Host and
time release nothing. The provider checks every obligation's entry at
startup and every minute: one removed or shortened out of band (which
nothing can prevent, only detect) is a data-integrity incident (logged, a
`FenceEntryLost` event, a metric), reinstalled, and open, with the pool's
`FenceIntegrityHealthy` False, until an operator acknowledges its fence
once the exclusion is restored. That acknowledgement resolves no volume:
each volume the incident implicates stays refused new access until an
operator has checked its data and resolved it for that incident
(`volume resolve-integrity`), as a fenced client may have written
meanwhile. A returned lost host stays blocklisted until released
([docs/operations.md](docs/operations.md), *Fence obligations*,
*Releasing a fence*). An import's `qemu-img` (librbd, which latches) is
blocklisted for the OSDs' `ms_connection_idle_timeout` plus twice the
monitors' `auth_service_ticket_ttl`, plus 30 min, and at least
`--blocklist-duration`.

**qemu-img** parses an untrusted image: it runs under `prlimit` CPU and
address-space limits, without core dumps, with `PATH` as its only
environment, as its import's own cephx user (its keyring 0600 in a 0700
directory of its own; the provider's keyring is never named to it), and
dies with the provider (its parent-death signal is armed from a thread
pinned for its lifetime: the signal follows the forking thread). Running it under a separate uid or in a sandbox
(e.g. a systemd unit with `DynamicUser`, or bubblewrap) is a further
recommendation.

**Egress.** A tenant names the source's reference, so the provider fetches
what it names. Restrict it with `--allowed-registry` (every request is
checked, redirects and token services included), or filter the provider's
egress; the volume's message never shows what the remote answered.

## Imports

A disk artifact comes from a tenant, so the import treats it as hostile. A
qcow2 is written to a bounded scratch file, inspected with `qemu-img info`
and `qemu-img check` under resource limits (util-linux `prlimit`), and
converted with its backing file pinned to none. A layer larger than any disk
of the volume can take is refused before its download. At most
`--max-concurrent-imports` run at once; the others wait, `PROVISIONING`.

A volume whose import fails because of its source ends `FAILED`:

| Reason | When |
|---|---|
| `SOURCE_TOO_LARGE` | the disk (by its annotation, its qcow2 header, the qcow2 layer's size, or the layer's descriptor) does not fit the volume |
| `SOURCE_INVALID` | the source was read and is no acceptable disk: a qcow2 with a backing or external data file, encrypted, marked corrupt or refused by `qemu-img info`/`check`; a layer that does not decompress or does not match its digest or size; a disk of another size than its annotation; a malformed manifest of the ectobase artifact type |
| none | the source cannot be pulled: an unknown reference, a refusing registry, a registry not in `--allowed-registry`, an artifact of another type; or its import attempts ran out |

A failure on the provider's side or the network's (Ceph, a `qemu-img` that
cannot start, a `convert` after the disk passed inspection, a stalled,
reset or cut-off download, a registry that does not answer within
`--registry-idle-timeout`, a download that averages less than
`--import-min-throughput` (1 MiB/s) over a `--import-throughput-window`
(1 min) after `--import-throughput-grace` (1 min), an attempt longer than
`--import-timeout`) leaves
the volume `PROVISIONING`; a CreateVolume after `--import-retry-backoff`
(doubling) retries it. After `--max-import-attempts` failed attempts the
volume is `FAILED`. Registry credentials are never stored or logged.

## Development

Everything runs in the Nix dev shell (Go 1.27, Ceph 20.2 Tentacle, qemu with
rbd, util-linux, oras, the distribution registry, golangci-lint, docker CLI):

```
nix develop
make build       # go build -tags tentacle ./...
make binaries    # both binaries into bin/
make lint        # golangci-lint
make image       # build the Ceph test image with Nix and load it into Docker
make test        # loads the image, then runs every test against real Ceph
make test-vm     # the krbd tests, as root in NixOS VMs (needs /dev/kvm only)
make test-vm-6.12  # krbd on Linux 6.12, with aes attachment keys (no aes256k)
```

Or from outside the shell: `nix develop -c make test`.

Core and its `eri` module come from the Go module proxy at the commit
`go.mod` pins (`make bump-core REV=<core commit>` moves it). For work across
the repositories, `make dev-workspace` writes `../go.work`, which uses the
sibling checkouts; `GOWORK=off` builds without it.

go-ceph needs cgo and the build tag of the Ceph release: `tentacle` for Ceph
20. Every `go` command passes `-tags tentacle` (the Makefile and
`.golangci.yml` do), e.g. one package with the race detector:

```
go test -tags tentacle -race -count=1 ./pkg/rbdruntime/
```

### Tests

- Tests that need Ceph start the test container once per package
  (`internal/cephtest`, about 15 s): one mon, one mgr and one OSD on a
  file-backed BlueStore device, host networking on a free port. Docker must
  run for your user, and `make image` must have loaded the image (plain
  `go test` without it fails with the command to run). Override the image
  with `ECTOBASE_CEPH_TEST_IMAGE`. Packages run their clusters side by side;
  each container and its volume is removed when the package ends.
- The OCI tests run the CNCF distribution registry (`internal/ocitest`) and
  push raw and qcow2 fixtures, plain, gzip and zstd, and hostile ones
  (backing and data files, encryption, corruption, wrong bytes, zstd
  skippable frames). Its proxy injects faults: stalled, reset and cut-off
  downloads, manifests never answered, redirects.
- `pkg/rbdruntime/security_test.go` attacks the provider with a tenant's
  attachment key: the record, other images and objects, the blocklist, a
  writer without a watch after a Fence.
- `pkg/rbdruntime/hostfence_test.go` runs the lost host's zombie: a
  qemu-io that read its volume, then froze (SIGSTOP) until its monitor
  session (`mon_session_timeout`, lowered to 20 s for the test) and its
  watch were gone, and wrote after the recovery (Fence, Publish at a
  higher epoch, the new holder writing). Its write lands without
  `host_addresses` (the control) and fails with them. The zombie reaches
  the cluster from a loopback address of its own (127.0.0.2; the
  provider and the monitors are on 127.0.0.1) through an `LD_PRELOAD`
  shim, `testdata/bindaddr.c`, built with the dev shell's C compiler:
  librados has no option for its source address. The ranges the tests
  blocklist are removed when they end.
- krbd needs root and the `rbd` module, so the tests that map run in
  NixOS VM tests (`nix/vmtest`, `make test-vm`): a Ceph node runs the test
  container's bootstrap script as a service, a host node runs the Go test
  binaries the dev shell built, as root (the VMs share the host's
  `/nix/store`; `/dev/kvm` is all the host needs, no root). They point
  `internal/cephtest` at the VM cluster (`ECTOBASE_CEPH_TEST_CONF`,
  `ECTOBASE_CEPH_TEST_KEYRING`) instead of a container. `make test` runs
  everything else and skips them. `nix/vmtest/krbd-facts.py`
  (`vm-krbd-facts`) logs the krbd facts the node relies on. The hosts run
  nixpkgs' default kernel (6.18), which maps with Ceph 20's `aes256k`
  keys; `make test-vm-6.12` (`vm-krbd-6-12`, `nix/vmtest/krbd-6-12.py`)
  boots Linux 6.12, which cannot: a Stage with such a key fails, naming
  the cause, and, the monitors allowing `aes` too, `test/endtoend` maps
  with the keys of `--attachment-key-type=aes`
  (`ECTOBASE_ATTACHMENT_KEY_TYPE`).
- `internal/blockio` reads and writes a staged device with `O_DIRECT`, as a
  hypervisor does, past the page cache.
- `pkg/rbdruntime` and `pkg/krbdplugin` run core's conformance suites
  (`TestConformance`; krbdplugin's also on a fake kernel,
  `TestConformanceFake`, in `make test`); `test/endtoend` imports a
  qcow2+zstd disk, publishes, stages and reads it through krbd, and runs the
  storage side of a live migration across simulated hosts (A→B→C→A with
  a writing guest, crashes of the provider and of the agent in the middle,
  an abort, the target dying after it), and an incident between a host's
  binding and its Stage, which leaves the host no backend access, under
  `make test-vm`.
- `cmd/ectobase-ceph-volumeprovider`'s `TestRunWithTheChartsRBAC` runs
  central (envtest's kube-apiserver and etcd, downloaded into `bin/k8s` by
  `make envtest-assets`, and core's `ectobase-apiserver`, a Go tool of
  `go.mod`) and the volumeprovider as the chart's ServiceAccount, with
  only the rights the chart binds: it refuses to start until its VolumePool
  exists and registers that identity, as the chart's Job does, then a Volume
  and a grant are made, its bound host is authorized, both are removed, and
  no request is refused.
- A whole `make test` takes a few minutes.
- A Ceph version bump in nixpkgs changes the image tag: update
  `CEPH_TEST_IMAGE` in the Makefile and `cephtest.DefaultImage`, and the
  go-ceph build tag if the Ceph release name changes.

## Deployment

See [docs/operations.md](docs/operations.md): systemd units or the Helm
chart ([deploy/helm](deploy/helm/ectobase-provider-ceph)), flags, the
provider's cephx caps, host requirements, Fencing and egress.

## Known gaps

- No encryption, no QoS (QoS design: spec §7, client-side librbd
  `rbd_qos_*` settings), no snapshots or clones, no image cache across volumes.
- Delegation to cells is off (`--enable-delegation`).
- The VolumePlugin needs root and the `rbd` module: krbd, unlike the earlier
  qemu-storage-daemon node, cannot run unprivileged.
- A mapping that meets a dead owner's lock fails until the provider's
  Fence breaks the lock; core fences before the next epoch runs.
- A volume mapped read-write does not grow: ExpandVolume is `CONFLICT`
  until it is unstaged (its exclusive owner keeps the lock, and Ceph grows
  an image only under it).
- Live migration is experimental (`--experimental-volume-writer-handoff`): see
  what was tested in docs/operations.md, *Live migration*.
- A host that rebooted cannot
  say that its volumes are flushed: they need a Fence, and an operator releases it.
  After a reboot no volume that was mapped read-write maps again on any host before
  that Fence: the image's lock is still the old client's.
- Live migration of a staged volume needs a hypervisor that drains
  in-flight requests before the switchover (cloud-hypervisor's virtio-blk
  does); the earlier qemu-storage-daemon vhost-user-blk node lost them.
- A qcow2 import needs scratch space in `--state-dir`: at most
  `size + size/16 + 64 MiB` per running import.
- A Fence without host addresses cannot see a client of the fenced user that
  has no monitor session and neither watches nor locks the image (see
  *Security*). A lost host's Fence cuts off every client at its storage
  addresses; a host that changed its address while partitioned is fenced at
  its last reported one. A host whose storage address is also a Ceph
  daemon's (a hyperconverged host running OSDs) is not fenced by address.
- Fence entries stay until released: a host back from a loss cannot map
  volumes before an operator releases its obligations. An entry removed out
  of band is reported and reinstalled, but a fenced krbd client may have
  written while it was missing. Obligations are per pool: a range shared by
  two pools is released in each.
- Imports: a registry sending at exactly the throughput floor (1 MiB/s)
  holds an import slot for `--import-timeout` per attempt, about 30 h over
  5 attempts.
- The snapshot reaper removes every snapshot id an image's header names,
  and a holder can write its header: the pool must hold ectobase volumes
  only, and is incompatible with snapshot-based mirroring or backup.
- DeleteVolume drops the volume's record, then removes its namespace: a
  CreateVolume of the same id in between would see its volume removed by a
  retried DeleteVolume. Core never reuses a volume id.
- An attachment's key can snapshot its image and write data objects past
  its end: the provider reaps the snapshots its header names; the pool's
  quota bounds the rest (snapshot ids it does not name, their clones, the
  objects), DeleteVolume removes them. Ceph has no per-namespace quota: a
  pool per tenant class isolates tenants' space.
- Imports have no per-registry or per-tenant share of
  `--max-concurrent-imports` (no per-tenant fairness): the throughput floor
  frees a slot a slower registry holds, but a tenant may fill every slot
  with fast imports, or ones at the floor.
- A killed `qemu-img`'s watch outlives a provider crash for 30 s: a
  DeleteVolume in that time is `IN_USE`.
- Nothing is migrated from an earlier layout (the record moved out of the
  volume's namespace): nothing was deployed.
- Record updates are serialized per volume by its `cls_lock`.
- The volume plugin keeps a few hundred bytes for every attachment ever staged on
  its host, and never prunes them.
- Without `--device-group` the hypervisor must run as root (the staged
  devices are root's, mode 0600).
- The images are not published yet (`make images` builds and loads them);
  neither is the Ceph test image. CI will push both to GHCR.
