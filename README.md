# ectobase-provider-ceph

Ceph RBD storage for [ectobase](../ectobase):

- **`pkg/rbdruntime`**, an ERI **VolumeRuntime** backend: creates RBD volumes,
  imports them from an [OCI disk artifact](../ectobase/docs/oci-disk-artifact.md)
  (raw or qcow2, optionally gzip or zstd), expands, deletes, publishes a cephx
  user per attachment, promotes and fences.
- **`pkg/qsdnode`**, an ERI **VolumeNode**: stages a published volume on a host
  as a vhost-user-blk socket served by `qemu-storage-daemon` over librbd, for
  cloud-hypervisor.
- **`cmd/ectobase-ceph-volumepoollet`**: core's volumepoollet with the
  rbdruntime in-process. **`cmd/ectobase-ceph-volumenode`**: the host agent;
  point core's poollet `--volume-node-endpoint` at it.

Both pass core's ERI conformance suites against a real Ceph cluster.

## Layout on Ceph

- One RADOS pool per VolumePool (`--ceph-pool`), with the rbd application.
- One RBD namespace per Volume, named by its id, holding the image `disk`.
  The namespace is the volume's cephx isolation boundary.
- The RADOS object `ectobase.state` in the namespace: the volume's record as
  JSON (first size, source, import state, attachments, ERI epoch tracker),
  changed only under its `cls_lock`.
- One cephx user per attachment, `client.ecto-<attachment>`, with
  `mon 'profile rbd' osd 'profile rbd pool=<pool> namespace=<volume>'`
  (`profile rbd-read-only` for a read-only publish).

## Imports

A disk artifact comes from a tenant, so the import treats it as hostile. A
qcow2 is written to a bounded scratch file, inspected with `qemu-img info`
and `qemu-img check` under resource limits (util-linux `prlimit`), and
converted with its backing file pinned to none. A volume whose import fails
because of its source ends `FAILED`:

| Reason | When |
|---|---|
| `SOURCE_TOO_LARGE` | the disk (by its annotation, its qcow2 header, or the qcow2 layer's size) does not fit the volume |
| `SOURCE_INVALID` | the source was read and is no acceptable disk: a qcow2 with a backing or external data file, encrypted, marked corrupt or refused by `qemu-img info`/`check`; a layer that does not decompress, ends early or does not match its digest; a disk of another size than its annotation; a malformed manifest of the ectobase artifact type |
| none | the source cannot be pulled: an unknown reference, an unreachable or refusing registry, an artifact of another type |

A failure on the provider's side (Ceph, a `qemu-img` that cannot start, a
stalled download) leaves the volume `PROVISIONING`; the next CreateVolume
retries it. Registry credentials are never stored or logged.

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
```

Or from outside the shell: `nix develop -c make test`.

The sibling checkouts `../ectobase` (core and its `eri` module) and
`../apiserver-kit` are used through `replace` lines in `go.mod`.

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
  (backing and data files, encryption, corruption, wrong bytes).
- `internal/vhostblk` is a minimal vhost-user-blk frontend that reads a staged
  volume like a hypervisor.
- `pkg/rbdruntime` and `pkg/qsdnode` run core's conformance suites
  (`TestConformance`); `test/endtoend` imports a qcow2+zstd disk, publishes,
  stages and reads it through vhost-user-blk.
- A whole `make test` takes a few minutes.
- A Ceph version bump in nixpkgs changes the image tag: update
  `CEPH_TEST_IMAGE` in the Makefile and `cephtest.DefaultImage`, and the
  go-ceph build tag if the Ceph release name changes.

## Deployment

See [docs/operations.md](docs/operations.md): flags, the provider's cephx
caps, host requirements, and the volume node's systemd unit
([deploy/systemd](deploy/systemd/ectobase-ceph-volumenode.service)).

## Known gaps

- No encryption, no QoS (QoS design: spec §7, client-side librbd
  `rbd_qos_*` settings), no snapshots or clones, no image cache across volumes.
- A read-only attachment cannot be staged: qemu's rbd driver always opens
  images read-write, so `qsdnode` answers `UNSUPPORTED`. Core never stages
  read-only.
- A qcow2 import needs scratch space in `--state-dir`: at most
  `size + size/16 + 64 MiB` per running import.
- Blocklist entries expire after Ceph's default hour; a fenced client has no
  key by then, so it cannot authenticate again.
- Record updates are serialized per volume by its `cls_lock`.
- The volume node's tombstones and active epochs reset on a host reboot
  (its state is on `/run`); until then they are never pruned.
- Without `--socket-group` the hypervisor must run as the volume node's user.
- Container images of the binaries are not built yet: a pure Nix flake cannot
  build modules that `replace` sibling checkouts. They follow once core is
  published. The Ceph test image will be published to GHCR from CI once the
  remotes exist.
