---
title: "How it works"
description: "Where a disk is, who holds its keys, and how a host lets go of it"
---

# How it works

The provider keeps one rule: **at most one host can write to a disk.** Everything on this page serves it. What happens
when a host is lost has [its own page](fencing.md).

```mermaid
flowchart LR
  subgraph central
    P[volumeprovider]:::central
  end
  subgraph host["host of a cell"]
    C[computelet]:::cell --> V[volumeplugin]:::host
    V --> D["/dev/mapper/ectobase-…"]:::host
    D --> G[the VM's process]:::host
  end
  subgraph ceph["Ceph"]
    I[(image of the disk)]
    R[(record of the volume)]
    B[blocklist]
  end
  P -- "users, records, blocks" --> ceph
  D -- "kernel RBD, only this image" --> I
  classDef central fill:#6d5bd0,color:#fff,stroke:none
  classDef cell fill:#2f8f83,color:#fff,stroke:none
  classDef host fill:#c2703d,color:#fff,stroke:none
```

## From the Volume to the VM { #steps }

1. **Make the disk.** The volumeprovider makes an RBD image for the Volume and writes the source into it.
2. **Choose the host.** A cell binds the VM to a host, and asks the provider to authorize that host for the disk.
3. **Hand out a key.** The provider makes a Ceph user for this host and this disk, and answers with its key. The key opens
   only this image, and only from the storage addresses of this host.
4. **Connect it.** The volumeplugin maps the image with the kernel's RBD client, and puts a device-mapper device over it. The
   VM's process opens that one.
5. **Let go.** When the VM moves or ends, the volumeplugin flushes the disk, disconnects it and signs that it did. Only
   then does the provider let the next host in.

## What is in Ceph { #layout }

Each volume has a namespace of its own in the pool, with one image named `disk`. The namespace `_ectobase-system` has the
records: who holds each volume, up to which epoch, and what is blocked. All decisions are made on them, under a lock in
Ceph. So a provider that crashes goes on where it stopped, and two that run at once do not contradict each other.

[Ceph users and objects](../reference/ceph.md) has all names and rights.

## One key for one host { #keys }

- Each authorization has a user of its own, `client.ecto-<attachment>.<number>`. A name is never used twice.
- The key opens the image from the storage addresses of its host only. When these change, the rights follow, and the
  key stays.
- Each user states an address that no machine has, drawn at random. It is what a Fence blocks: all connections of this
  disk on this host, and nothing else of the host.
- The key goes from the plugin to the kernel. It is in no file, on no command line and in no log.

If Ceph or the provider does not answer for a while, nobody loses what they have. VMs that run go on, and new ones wait.

## How a host lets go { #letting-go }

A deleted Ceph user does not stop a client that is connected: it writes on until its tickets run out. So the provider
does not count on that. It waits for one of these:

| End | How | What it leaves |
|---|---|---|
| **released** | the volumeplugin flushed the disk, disconnected it and signed that | nothing |
| **fenced** | Ceph refuses the client, whatever the host says or does | a block, for some hours |
| **over** | the host says that it restarted, or that Ceph had cut it off. The provider blocks the client, then releases it | a block, for some hours |

The signature is checked with the CA of the host's cell. If a host lets go but cannot say whether every write arrived, the
VM is recovered instead of moved ([A host that is not sure of the last
writes](https://ectobase.dev/operate/machines/#a-host-that-is-not-sure-of-the-last-writes)).

The plugin never disconnects a disk by force. While something has the device open, or Ceph does not answer, it waits
and tries again. If only devices are left that the host itself put on the disk, and nobody uses them,
[it removes them](../install/hosts.md#udev).

A disk that is mapped for writing holds the exclusive lock of its image. A second mapping for writing fails at once,
on any host.

## Images are not trusted { #imports }

A disk image comes from a user, so the import treats it as hostile. A qcow2 image goes into a file of limited size. Then
`qemu-img` inspects and converts it, under limits for time and memory and with a Ceph user that can write only this one
disk. An image with a backing file, with encryption or with errors is refused.

[Image imports](../operate/imports.md) has the limits and how to set them.

## Cells without central { #cells }

The provider serves each cell from the cell's own API, besides central. While central is away, a cell can start and recover its
VMs with the disks they have. New Volumes have to wait for central.

The provider learns of the cells from central, keeps them in a ConfigMap, and starts with those if central is away. A
new cell needs no change here.
[A provider that serves cells directly](https://ectobase.dev/operate/providers/#a-provider-that-serves-cells-directly)
has more.

## Limits { #limits }

- **A user can use more room than the disk has.** The key of a disk allows snapshots and writes past the end of the
  image. The provider removes the snapshots every 10 minutes and at each change of the holder. The rest goes with
  the disk. Until then the [quota of the pool](../install/ceph.md#pool) limits it.
- **Hosts are trusted.** Root on a host can read the disks that are in use there.
- **Data is not encrypted** by the provider, neither in Ceph nor on the way.
