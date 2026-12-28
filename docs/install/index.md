---
title: "Install"
description: "What gets installed where, in which order, and what to decide before"
---

# Install

The provider has two halves, and one chart for both:

| Half | Where | What it does |
|---|---|---|
| volumeprovider | in central, one for each VolumePool | makes, fills, grows and deletes the disks in Ceph, decides which host may use one, and cuts off lost hosts |
| volumeplugin | in the cell, on each host | connects a disk to the host with the kernel's RBD client, and says when the host let go of it |

## The order

1. [Prepare Ceph](ceph.md): a pool, a user for the provider, and keys that your hosts' kernel can use.
2. [Prepare the hosts](hosts.md): the kernel, the network, the group of the VMs' processes, and a udev rule.
3. [Install both halves](helm.md) and make the class that users name.
4. [Make a VM with a disk](../use/index.md) to see that all of it works.

Without Helm, or without Kubernetes on the hosts, see [Install without the chart](manual.md).

## Decide before the first disk { #decide }

These are hard to change later:

| Decision | Why |
|---|---|
| [IPv6 or IPv4 for the monitors](ceph.md#monitors) | with IPv4, in a large cluster, a fence can hit a disk that it was not meant for |
| [how many pools](ceph.md#several-pools) | Ceph has a quota for a pool, not for a tenant |
| [the pool of the fence record](ceph.md#several-pools), if there are several | the first provider that starts claims it for the whole Ceph cluster |
| [the range of the clients' addresses](ceph.md#monitors) | all pools of one Ceph cluster need the same |
