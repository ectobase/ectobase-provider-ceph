---
title: "Ceph users, objects and metrics"
description: "Every user and object that the provider makes in Ceph, with their rights, and the metrics it serves"
---

# Ceph users, objects and metrics

What the provider makes in your Ceph cluster, so that you can recognize it. [How it works](../how-it-works/index.md) says what it is
for, and [What stays](../operate/index.md#cleanup) when it goes.

## Users { #users }

| User | Who uses it | Rights |
|---|---|---|
| the provider's, for example `client.ectobase` | the volumeprovider. You [make it](../install/ceph.md#user) | `mon 'allow *'`, and `profile rbd` on its pool for `osd` and `mgr` |
| `client.ecto-<attachment>.<number>` | one host, for one disk | the objects of this image, from the storage addresses of this host |
| `client.ectoimport.<volume>.<try>` | `qemu-img`, for one import | the objects of this image, from anywhere |
| `client.ectobase-fence-ask.<pool ID>.<random>` | the provider itself, for some seconds | [below](#fence-ask) |
| `client.ectobase-fence-record` | nobody | none. It says which pool has the fence record |

The rights of a host's user, exactly:

```text
mon 'allow r network <the client's address>'
osd 'allow pool=<pool> namespace="" object_prefix rbd_info class rbd metadata_list,
     allow r class-read pool=<pool> namespace=<volume> object_prefix rbd_directory,
     allow r class-read pool=<pool> namespace=<volume> object_prefix rbd_id.disk,
     allow rwx pool=<pool> namespace=<volume> object_prefix rbd_header.<image ID>,
     allow rwx pool=<pool> namespace=<volume> object_prefix rbd_data.<image ID>.,
     allow rwx pool=<pool> namespace=<volume> object_prefix rbd_object_map.<image ID>'
```

- Each line for `osd` is there once for each storage address of the host, with `network <address>/32` or `/128`.
- A disk that is only read, and the new host of a live migration before its turn, have `r class-read` in place of `rwx`.
- The user can use its image only. It cannot make images, reach another volume or the records, or change the blocklist.
- After a Fence it can read the monitors' maps and the size of its image, and no data.

### The user that asks the OSDs { #fence-ask }

To end a block, the provider has to ask each OSD for its connections, and an OSD tells that only to a user with `allow *`. So the
provider makes one for each pass, with `mon 'allow r'` and `osd 'allow * network 192.0.2.1/32'`. Nobody has that address, so **the key
can read and write no data**. It can give orders to the OSDs, for example change an option. That is why it exists for seconds only, and is never
in a file, a Secret or a log. [Without automatic ends](../operate/blocks.md#switch) says how to do without it.

## Objects { #objects }

In the pool of a VolumePool:

| Namespace | Object | What it is |
|---|---|---|
| `<volume>` | the image `disk` | the data of one volume. Features: `layering`, `exclusive-lock`, `object-map`, `fast-diff`, `deep-flatten` |
| `_ectobase-system` | `volume.<volume>` | its record: size, source, state of the import, who holds it |
| `_ectobase-system` | `fence-obligations.<fsid>` | the [fence record](../how-it-works/fencing.md#record), in one pool of the cluster only |
| `_ectobase-system` | `fence-obligations.<fsid>.entries` | a lock for it |
| `_ectobase-system` | `fence-obligations.<fsid>.lost-<time>` | the copy of a record that was lost |

`<volume>` is the volume's ID, as in `status.handle` of the Volume. Never change the objects in `_ectobase-system`.

## Entries on the blocklist { #blocklist }

`ceph osd blocklist ls` shows those of the provider as `<address>:0/0`. The address is from `client-range`: by default `100::/64` with IPv6
monitors and `240.0.0.0/4` with IPv4. They are listed until `2106-02-07T06:28:15Z`.

Entries for imports end earlier: after `ms_connection_idle_timeout`, twice `auth_service_ticket_ttl` and 30 minutes, and at least after
`blocklist-duration`. Ceph adds some of its own, for example when a manager changes.

## Metrics { #metrics }

They are off until you set `metrics-bind-address`. [Watch these](../operate/index.md#metrics) says when to alert.

| Metric | Counts for | Meaning |
|---|---|---|
| `ectobase_ceph_fence_integrity_healthy` | pool | 1, or 0 while an incident is open or the fence record is lost |
| `ectobase_ceph_fence_open_incidents` | pool | incidents that nobody has acknowledged |
| `ectobase_ceph_fence_incidents_total{kind, reinstalled}` | this process | incidents since its start. `kind` is `missing` or `shortened` |
| `ectobase_ceph_volume_integrity_unresolved` | Ceph cluster | volumes whose data somebody has to check |
| `ectobase_ceph_fence_obligations{cell}` | Ceph cluster | Fences that are not in effect yet, by the UID of the cell |
| `ectobase_ceph_fence_obligation_limit` | this process | how many of them a cell may have |
| `ectobase_ceph_client_blocks` | Ceph cluster | blocks that stand |
| `ectobase_ceph_fence_removal_held{reason}` | pool | blocks that cannot end by themselves, by [reason](../operate/blocks.md#held) |

Those that count for the whole Ceph cluster are the same at each provider. Take the highest of them, not the sum.
