---
title: "Contribute"
description: "Build and test the provider, what each test shows, and where the rules for a change are"
---

# Contribute

The rules are those of ectobase: [Conventions](https://ectobase.dev/contribute/conventions/),
[Testing](https://ectobase.dev/contribute/testing/), [Continuous integration](https://ectobase.dev/contribute/ci/),
[Dependencies](https://ectobase.dev/contribute/dependencies/) and [Release](https://ectobase.dev/contribute/releasing/).
This page has what is different here.

## Build and test

[Nix](https://nixos.org/download/) brings every tool, Ceph's libraries too. The tests start a small Ceph in Docker, or in VMs that need
`/dev/kvm`. None needs root.

```sh
nix develop
make build lint
make test              # every Go test, against a real Ceph in Docker. 25 minutes
make test-simulator    # hosts that are lost, reboot and return, in core's simulator with a real Ceph
make test-vm           # everything that maps a disk, on a host and with a Ceph in VMs
```

**The build tag.** go-ceph needs the name of the Ceph release: `tentacle` for Ceph 20. The Makefile sets it. For a `go` command of your
own:

```sh
make image             # once: the test's Ceph, for Docker
go test -tags tentacle -race -count=1 ./pkg/rbdruntime/
```

Most of the time of `make test` goes into this package, as its tests wait for Ceph. With `-run` you run only those that you need.

`make ci` lists what CI runs, and `make ci GROUP=<name>` runs a group as CI does.

| You changed | Run |
|---|---|
| a flag or `go.mod` | `make generated` |
| the chart | `make chart-golden`, and read the diff |
| a page | `nix run .#docs-serve` to see it, and `nix build .#docs` to check the links |
| the volumeplugin, or anything that maps a disk | `make test-vm` |
| how a client is blocked, or how a block ends | `make test-vm-block-ends test-vm-fence-forced` |

## What each test shows { #tests }

| Command | What it runs | What it shows | CI |
|---|---|---|---|
| `make test` | every Go test, with Ceph in Docker, a registry and an API server | both halves, imports, the chart, the rights in central. No disk is mapped | group `unit` |
| `make test-simulator` | the provider in core's simulator, with Ceph in Docker | hosts that are lost, reboot and return, and that no old holder writes ([below](#simulator)) | `simulator` |
| `make test-vm` | a VM with Ceph and one with the volumeplugin | the kernel's RBD client: connecting, letting go, live migration, a client that lost its network | `vm` |
| `make test-vm-6.12` | the same with Linux 6.12 | that kernel refuses `aes256k` keys, and works with `aes` | `vm-kernel` |
| `make test-vm-block-ends` | two hosts, and a Ceph whose tickets live a minute | a client that was cut off writes nothing, neither before nor after its block has ended by itself. Two controls show that its writes land if a pass is told something wrong | `block-ends` |
| `make test-vm-fence-forced` | the same machines | what [ending a Fence by force](operate/blocks.md#force) lets through: the old client writes over the new one's data | `fence-forced` |
| `make test-vm-facts` | two hosts and a Ceph | prints what the plugin relies on in the kernel and in udev. It fails only if a step fails | `vm-kernel` |

- The Go tests run core's conformance suites for both halves. Those for the volumeplugin run on a kernel that is played by the test, and in
  `make test-vm` on a real one.
- `cmd/ectobase-ceph-volumeprovider` runs central with exactly the rights that the chart gives, and fails if one is missing.
- `pkg/rbdruntime` checks that the rights of [the provider's user](install/ceph.md#user) are enough, and those of a host's user not too many.
- `ECTOBASE_HANDOVER_TIMES=<n> make test-vm` measures the steps of a live migration.

### With VMs and with containers { #vm-tests }

The `test-vm` targets are [tests with several machines](https://ectobase.dev/contribute/vm-tests/), which also says how to
write one. They need `/dev/kvm`, up to 9 GB of memory and no root. `nix/vmtest` has the machines and the scripts.

On your computer the machines are NixOS VMs. On GitHub those of `test-vm`, `test-vm-block-ends` and `test-vm-fence-forced`
are containers. `VMTEST_MACHINES=containers make ci GROUP=block-ends` runs one as GitHub does, in a VM.

All checks run in both. [Containers share one kernel](https://ectobase.dev/contribute/vm-tests/#containers), but each mapped
disk has a Ceph client of its own there too, with its own key, address and connections. So a client that was cut off is
still tested against another one that has the disk now, and Ceph tells the two apart as it does with two hosts.

What only VMs show:

| | Why | Where |
|---|---|---|
| Linux 6.12 | the test needs a host with this kernel | `make test-vm-6.12`, always VMs |
| what a host's udev does with the device of a disk | a container has no udev | `make test-vm-facts`, always VMs |
| the other tests with the kernel of nixpkgs, and with a kernel for each host | the kernel of a runner is Ubuntu's | the `test-vm` targets on your machine |

So run `make test-vm test-vm-block-ends test-vm-fence-forced` on your machine before a release, and before you change how a disk
is mapped or how a client is cut off.

### In the simulator { #simulator }

`make test-simulator` runs both halves in [core's simulator](https://ectobase.dev/providers/simulator/). Only the kernel of the
hosts is replaced: for each disk that is connected, a process with the disk's key writes numbered blocks. The test reads the disks all the time. It fails if a block of an
older holder lies over one of a newer, or if a write that Ceph had confirmed is gone.

| It does not show | Where that is |
|---|---|
| the kernel's RBD client: connecting, flushing, a disk that hangs, what it does after a block | `make test-vm`, `test-vm-6.12`, `test-vm-block-ends` |
| a guest that boots, and its file system after its host was lost | [ectobase-e2e](https://github.com/ectobase/ectobase-e2e) |
| a real loss of power | ectobase-e2e |
| several OSDs and copies | `test-vm-block-ends`, which has two OSDs |
| live migration | `make test-vm` |
| load, many hosts, and an OSD that is marked down but runs on | nowhere |

## Where things are

| Path | What is in it |
|---|---|
| `pkg/rbdruntime` | the volumeprovider's side: disks, users, records, Fences and blocks. `VolumeRuntime` of ERI |
| `pkg/krbdplugin` | the volumeplugin: connecting disks and letting go. `VolumePlugin` of ERI |
| `pkg/rbdconn` | the connection that one half gives to the other |
| `cmd/` | the two programs |
| `internal/cephtest`, `hack/ceph-test` | the Ceph of the tests |
| `test/endtoend` | both halves together, on a real kernel |
| `nix/vmtest` | the tests with several machines |

## Update Ceph { #update-ceph }

Ceph comes from the flake's nixpkgs. When its version changes there:

1. Set `CEPH_TEST_IMAGE` in the Makefile and `DefaultImage` in `internal/cephtest` to the new version. They have to be the same.
2. For another release of Ceph, change the build tag in the Makefile, `.golangci.yml` and `hack/ci-groups.sh`, and add the release to
   `QualifiedCephReleases` in `pkg/rbdruntime` once its live migration is tested.
3. Run all tests, the `test-vm` targets [with VMs](#vm-tests) too: in CI some of them have only the kernel of Ubuntu.

## Follow core { #follow-core }

The workflow `bump-core` opens a pull request that moves [core](https://github.com/ectobase/ectobase), at once when core is
released, and each Monday to its newest commit. There is one such pull request, and a newer run updates it. By hand:

```sh
make bump-core generated REV=<a commit of core>
```

This changes `go.mod` and the flake's input together. `go.mod` names a commit of core, also for a release.
To build against a checkout of core beside this one, run
`make dev-workspace` ([Work across the repositories](https://ectobase.dev/contribute/repositories/)).

## Images of main { #images }

The workflow `images` publishes the images of the newest commit of `main`, with its short hash as the tag. The
[end-to-end tests](https://e2e.ectobase.dev) pull them. They are not releases, and are deleted after 30 days:
[Images of main](https://ectobase.dev/contribute/ci/#images).
