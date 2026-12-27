---
title: "Fences and blocks"
description: "How a lost host is cut off from a disk, and when the block of it ends"
---

# Fences and blocks

When a host is lost, nobody can ask it whether its VM still writes. So ectobase orders a **Fence**, and the provider
lets Ceph cut that host off from the disk. The VM can then start elsewhere at once. What stays for some hours is a
**block** in Ceph. It ends by itself.

[A lost host](../operate/lost-host.md) says what you see and do. This page says why.

## What a Fence does { #fence }

1. The provider writes down what it is about to block, in the fence record.
2. It puts the address of the disk's client on Ceph's OSD blocklist, and checks that Ceph has it.
3. It takes away the user's right to the data, and breaks its lock of the image.
4. It answers that the Fence is in effect. Now the next host gets the disk.

It works without a word of the host, and also if Ceph never saw a connection of it. The other disks of the host go on.
What the old client still sends is refused, also when it comes back after hours.

If any step fails, the Fence is not in effect, and ectobase tries again. Until then the disk goes to nobody else.

The user of the old client stays until shortly before the block ends, with no access to data. With it a host that comes
back can log in and learn that it was cut off.

## When a block ends { #end-of-a-block }

The kernel's RBD client writes again as soon as its block is gone, unless it has lost everything that it needs for that.
So a block does not end after a fixed time. The provider ends it once Ceph itself shows that the client can write no more:

- no OSD accepts the client's tickets any longer. Ceph changes the secrets behind them about once an hour, and two
  changes have to pass;
- every OSD has answered that it has no connection of the client.

With Ceph's defaults that takes **about 3 to 4 hours**, and up to 5 in a cluster that was just made. It needs
Ceph 20.2.4 or later. No host is asked, and nobody has to do anything. The provider looks at least every 15 minutes, and goes
on after a restart.

What does **not** end a block: that the host is back, that it says it let go, that its Host object or the Volume was
deleted, a restart of the provider, or time alone.

[A block that does not end](../operate/blocks.md#held) says what can hold it.

## What ectobase shows of it { #unfence }

The Fence object in the API says what is left, in `status.enforcers`:

| `block` | Meaning | What you do |
|---|---|---|
| `EndsByItself` | the block stands, and the provider ends it | nothing. After a day, look at [what holds it](../operate/blocks.md#held) |
| `Stands` | the Fence is not in effect yet, or only an operator can end the block | read `message`. If you have to act, the whole command is in it |
| `Lifted` | nothing is left | nothing. The Fence object goes |

The deletion of a VM or a namespace does not wait for a block that ends by itself.

## The fence record { #record }

There is one record for each Ceph cluster, shared by the providers of all its pools. It has every block that somebody
still needs, called an **obligation**. So no provider can take away what another one put there.

Every minute each provider compares the record with the blocklist. If a block is missing, somebody removed it by hand. The
provider puts it back at once. But in between the old client may have written, so it opens an **incident**:
an operator has to look at the data. [Incidents](../operate/incidents.md) says how.

!!! danger "Never use `ceph osd blocklist rm` or `clear` on these entries"

    The old client can write again the moment its entry is gone, beside the VM that has the disk now. To end a block early,
    use [`fence release`](../operate/blocks.md#release).

Entries of the provider are listed until 2106, the latest time that Ceph can write down. That is how you tell them from others in
`ceph osd blocklist ls`. Imports are the exception: their blocks last a few hours and then expire, as `qemu-img` does not
write again after one.

## Two disks with the same address { #same-address }

Each disk in use has a random address, and nobody compares them. With IPv4 monitors two can get the same one. If one of the two is
fenced, the other is cut off too. Nobody writes who must not, but a VM that did nothing wrong gets I/O errors.
[How to recognize it](../operate/troubleshoot.md#same-address), and [how likely it is](../install/ceph.md#monitors).

With IPv6 monitors the addresses have 64 random bits, and this does not happen.

## What many blocks cost { #cost }

Each disk that was in use on a lost host leaves one. Measured with Ceph 20.2.4 and Linux 6.18 in one VM, with 3 monitors and
2 OSDs, median values:

| Blocks | 0 | 1,000 | 5,000 | 20,000 |
|---|---|---|---|---|
| size of the OSD map | 2 KB | 57 KB | 277 KB | 1.1 MB |
| reading the fence record, at each authorization | 67 B | 0.35 MB, 14 ms | 1.9 MB, 44 ms | 7.8 MB, 239 ms |
| adding one block | 1.1 s | 1.1 s | 1.1 s | 2.4 s |
| fencing 100 disks of a lost host | 35 s | 41 s | 76 s | not measured |
| authorizing a host for a disk | 0.13 s | 0.17 s | 0.44 s | not measured |

The other disks kept writing during it. Clusters with many OSDs or many hosts were not measured.
