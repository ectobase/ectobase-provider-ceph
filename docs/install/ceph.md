---
title: "Prepare Ceph"
description: "The pool, the provider's user, the monitors' addresses, and keys that the hosts' kernel can use"
---

# Prepare Ceph

You need a Ceph cluster of version 20.2 and its administrator's key. The commands run where `ceph` works.

## 1. Check the monitors { #monitors }

```sh
ceph version
ceph mon dump
```

- **Version 20.2.4 or later.** Before that, the block of a lost host stays until an operator
  [releases it](../operate/blocks.md).
- **Every monitor has a `v2` address.** The hosts speak only that protocol (msgr2). A cluster with `v1` alone is refused.
- **All monitors have addresses of one family**, IPv4 or IPv6. With both, no host becomes ready (`ClientAddresses`).

**Prefer IPv6 for a large cluster.** Each disk in use gets an address of its own that no machine has, drawn at random. A
Fence blocks that address. With IPv6 monitors it comes from `100::/64`, and two disks never share one. With IPv4 it
comes from `240.0.0.0/4`, and [two disks can get the same one](../how-it-works/fencing.md#same-address):

| Disks in use | One Fence hits another disk too | The loss of a host with 100 disks does |
|---|---|---|
| 1,000 | 1 in 268,000 | 1 in 2,700 |
| 10,000 | 1 in 27,000 | 1 in 270 |

The flag `client-range` sets another range. Nothing real may have an address in it: no host, no Ceph daemon and no
storage network. It has to be the same for every VolumePool of the Ceph cluster.

## 2. Make the pool { #pool }

One pool in Ceph for each VolumePool in ectobase:

```sh
ceph osd pool create ectobase
ceph osd pool application enable ectobase rbd
ceph osd pool set-quota ectobase max_bytes 1099511627776   # 1 TiB
```

!!! danger "This pool is for ectobase alone"

    The provider removes every snapshot that it finds on a disk's image, and the number of a snapshot counts for the
    whole pool. So it can remove those of other tools too. Never use the pool for other images, for snapshot-based
    mirroring (`rbd mirror` in snapshot mode), or with a backup tool that makes snapshots.

**Set a quota.** The key of a disk also allows writes past the end of its image, and snapshots, which take room in the
pool. Only the quota limits them, until the disk is deleted.

## 3. Make the provider's user { #user }

```sh
ceph auth get-or-create client.ectobase \
  mon 'allow *' \
  osd 'profile rbd pool=ectobase' \
  mgr 'profile rbd pool=ectobase' \
  -o ceph.client.ectobase.keyring
ceph config generate-minimal-conf > ceph.conf
```

`mon 'allow *'` is needed. The provider makes and deletes a user for each disk in use, blocks clients that are
cut off, and reads who is connected. Each of these is an order to the monitors. So keep this key as safe as that of an
administrator. [Ceph users and rights](../reference/ceph.md#users) lists all users that it makes.

The installation puts both files into Secrets.

## 4. Can your hosts use the keys? { #keys }

Ceph 20 makes keys of the type `aes256k`. The kernel of the hosts has to know it:

| Linux on the hosts | `aes256k` |
|---|---|
| 7.0 or later | works |
| 6.18, from 6.18.66 on | works |
| any other, such as 6.12 | does not work: no VM with such a disk starts there |

If all your hosts can, there is nothing to do. Otherwise let the disks use keys of the older type `aes`:

1. Allow it on the monitors, besides `aes256k`:

    ```sh
    ceph mon set auth_allowed_ciphers aes256k,aes
    ```

    From then on Ceph warns with `AUTH_INSECURE_KEYS_ALLOWED`, `AUTH_INSECURE_KEYS_CREATABLE` and, once there are such
    keys, `AUTH_INSECURE_CLIENT_KEY_TYPE`.

2. Set `attachment-key-type: aes` in the flags of the pool when you [install the provider](helm.md).

Leave `auth_preferred_cipher` and `auth_service_cipher` at `aes256k`. All other keys then stay of the newer type. Do not
take `aes` off the allowed ones while disks use it: their keys would no longer be accepted.

The flag counts for keys that are made after it was set.
[A key of the wrong type](../operate/troubleshoot.md#key-type) says what to do with the ones before.

## 5. Leave these options as they are { #options }

| Option of Ceph | Why |
|---|---|
| `osd_discard_disconnected_ops`, on by default | while it is off at an OSD, no block ends by itself |
| `ms_connection_idle_timeout`, 15 minutes by default | an OSD closes the connection of a lost host after it. Never set it to 0 |
| `auth_service_ticket_ttl`, 1 hour by default | a block ends about 3 to 4 of these after the Fence |

## Several pools { #several-pools }

Make a pool of its own, with a VolumePool, for each group of tenants that must not take room from the others: Ceph limits
the size of a pool, not of a tenant. Each has its own user.

The providers of one Ceph cluster share one record of everything that they blocked, the **fence record**. It is in one
pool, and the first provider that starts claims that for the cluster. So:

1. Choose the pool of the record, for example `ectobase`.
2. Give every VolumePool the flag `fence-record-pool: ectobase`. A provider with another one never gets ready, and its log names
   the right one.
3. Let every other provider's user reach the record too:

    ```sh
    ceph auth get-or-create client.ectobase-b \
      mon 'allow *' \
      osd 'profile rbd pool=ectobase-b, allow rwx pool=ectobase namespace=_ectobase-system object_prefix fence-obligations' \
      mgr 'profile rbd pool=ectobase-b' \
      -o ceph.client.ectobase-b.keyring
    ```

4. Give all of them the same `client-range`, `storage-cidr` and `fence-obligation-limit`, and the same `end-fence-blocks`.

To see which pool has the record of a running cluster, compare the ID in the first output with the second:

```sh
ceph auth get client.ectobase-fence-record
ceph osd pool ls detail
```

!!! danger "Never delete the pool of the record, or the user `client.ectobase-fence-record`"

    They say who is cut off. You may rename the pool. A new pool with the old name is not the same one, and every provider
    refuses it.
