---
title: "A lost host"
description: "What happens by itself when a host is lost, what to check, and when the blocks go"
---

# A lost host

A host does not answer any more, and VMs with Ceph disks ran on it. Mostly you have to do nothing for the disks. This page
says what happens in which order, and what to look at.

## What happens by itself { #by-itself }

| When | What |
|---|---|
| after [the time that ectobase waits for a silent host](https://ectobase.dev/how-it-works/failure/#what-happens-when-a-host-is-lost) | the host counts as lost, and ectobase orders a Fence for each of its disks |
| within a second or two for each disk | Ceph refuses the old host's writes. The Fence is in effect |
| right after | the VM starts on another host, with its disk. The guest sees a disk as after a power cut |
| 3 to 4 hours later | the provider sees that the old host can write no more, removes the block, and the Fence object goes |

While a block stands it disturbs nobody but the old client: neither the VM with its disk, nor the old host once it is back.

## What to check { #check }

1. **Do the VMs run again?**

    ```sh
    kubectl --context central get machines -A
    kubectl --context central get fences -A
    kubectl --context cell-a get fences -A
    ```

    A cell keeps the Fences of its own there. A Fence that is in effect has the condition `Complete`
    ([Recovery and fences](https://ectobase.dev/operate/fences/)). If one is not, `status.enforcers` has the reason. Often Ceph cannot be reached: see [When something is wrong](troubleshoot.md#fence-fails).

2. **Is the data fine?** The disk has what the guest had flushed. Look at the applications, as after a power cut.

3. **Is the old host really off?** You do not need to know it for the disks. It matters if you want to end a block early,
   and for [disks and networks of other providers](https://ectobase.dev/operate/remove-host/#confirming-that-a-lost-host-is-off).

4. **After a day: are the blocks gone?**

    ```sh
    cephctl fence list
    ```

    [`cephctl`](index.md#commands) is a short name for the provider's command. The column `ENDS` says what each block waits for. If any is
    still there after a day, see [A block that does not end](blocks.md#held).

## When the host comes back { #back }

It can take new disks right away, also while the old blocks stand.

- **If it was restarted**, there is nothing to do. It tells ectobase that its old VMs are over.
- **If it was only cut off**, its old VMs lose their disks with I/O errors, and ectobase stops them. Nothing that they write arrives.
- **If it comes back after the blocks are gone**, its old devices may hang. Nothing that they write arrives either. Restart the
  host to get rid of them.

A device that hangs although its host answers is in
[A disk that the host cannot let go of](troubleshoot.md#stuck-device).

## Do not { #do-not }

- **Do not remove entries with `ceph osd blocklist rm`.** The old host could write again, beside the new one.
- **Do not make a deleted Ceph user again.** It would have another key.
- **Do not force the end of a Fence** to make a VM start sooner. It does not wait for the block. It waits until the
  Fence is in effect.

## Many hosts at once { #many }

Each disk needs a Fence of about a second. In a small test cluster, 100 disks took 35 to 76 seconds. If a whole cell or room is lost, see
[Many hosts lost at once](https://ectobase.dev/operate/remove-host/#many-hosts-lost-at-once).

If OSDs were lost together with the hosts, the VMs start again, but no block ends until each OSD is back or purged.
