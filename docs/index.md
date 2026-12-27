---
icon: lucide/database
title: "Home"
description: "Persistent disks for ectobase's VMs, in a Ceph cluster"
hide:
  - navigation
  - toc
---

<div class="ectobase-hero" markdown="1">
<div class="ectobase-hero__content" markdown="1">

# Ceph disks

Persistent disks for the VMs of [ectobase](https://ectobase.dev), kept in a Ceph cluster. A disk outlives its VM and its
host: if a host is lost, Ceph cuts it off, and the VM starts elsewhere with the same disk.

[Install :material-arrow-right:](install/index.md){ .md-button .md-button--primary }
[Use](use/index.md){ .md-button }

</div>
<div class="ectobase-hero__logo" markdown="1">

![The logo of ectobase, an octopus in an astronaut's helmet](assets/logo.svg)

</div>
</div>

| What happens | The disk |
|---|---|
| the VM is powered off and on, restarts or crashes | stays |
| the VM moves to another host or another cell | goes with it |
| the host restarts or is lost | stays, and the VM starts elsewhere with it. What the guest had not flushed is missing, as after a power cut |
| the VM is deleted | stays, until you delete the Volume |

## When to use it

| Your VM | Take |
|---|---|
| has data that has to stay | a Ceph disk |
| has to start on another host soon after its own was lost | a Ceph disk |
| has to move live, without a restart | a Ceph disk. [Live migration](operate/live-migration.md) is experimental |
| keeps nothing on its disk, or copies its data by itself | a [disk on the host](https://local-ephemeral.ectobase.dev/), which needs no storage cluster |

## What you need

- An [ectobase](https://ectobase.dev/operate/install/) with a cell. The provider has a part in central and one on each host.
- A Ceph cluster, version 20.2, that central and all hosts reach. Take 20.2.4 or later, because
  [the block of a lost host](how-it-works/fencing.md#end-of-a-block) does not end by itself before that.
- A pool in it for ectobase alone.
- Hosts with a Linux that has the modules `rbd` and `dm_mod`, and [can use the keys of your cluster](install/ceph.md#keys).

## What it cannot do

- There is **no encryption**. A guest can encrypt its disk itself, for example with LUKS.
- There are **no snapshots, no clones and no limits for the I/O** of a disk. Each disk is imported from its image anew.
- A disk **cannot grow while a VM has it**, and never shrinks ([Grow a disk](use/grow-delete.md#grow)).
- One VM at a time has a disk.

!!! warning "A prototype"

    ectobase and this provider are prototypes. Nobody runs them in production yet, and a new version can need
    a new installation. [Status and limits](https://ectobase.dev/get-started/status/) says what works.
