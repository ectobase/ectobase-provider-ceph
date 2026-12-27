---
title: "Monitor, update, remove"
description: "What to watch, how to update the provider, what stays behind, and how to remove a host, a pool or the provider"
---

# Monitor, update, remove

This page is for the days when all is well. For the others there are [A lost host](lost-host.md) and
[When something is wrong](troubleshoot.md).

## Watch these { #metrics }

The volumeprovider serves metrics only if you set the flag `metrics-bind-address`, for example to `":8080"`
([Install](../install/helm.md#central)). They are then at `/metrics` of its pod, at the container port `metrics`.
The chart makes no Service for them: scrape the pods with the label `app.kubernetes.io/component: volumeprovider` in the
namespace `ectobase-providers`, for example with a `PodMonitor`.

| Metric | Alert if | What to do |
|---|---|---|
| `ectobase_ceph_fence_integrity_healthy` | it is 0 | [Incidents](incidents.md). New VMs of the pool do not get their disks |
| `ectobase_ceph_volume_integrity_unresolved` | it is above 0 | [check the data of these volumes](incidents.md#close) |
| `ectobase_ceph_fence_removal_held` | it is above 0 for a day | [A block that does not end](blocks.md#held) |
| `ectobase_ceph_fence_obligations`, for each `cell` | it comes near `ectobase_ceph_fence_obligation_limit` | [A cell that reached its limit](troubleshoot.md#limit) |
| `ectobase_ceph_client_blocks` | it only rises | the same as for `fence_removal_held` |

All providers of one Ceph cluster report the same `fence_obligations` and `client_blocks`. Take the highest, not the sum.
[Ceph users, objects and metrics](../reference/ceph.md#metrics) lists all of them.

In Ceph, watch the health of the cluster and how full the pool is.

**Also in the log of the provider:**

| Line | Meaning |
|---|---|
| `removed snapshots a holder made`, `the image differs from its record` | a VM's host used the key of its disk for more than the disk. Ask who runs that VM |
| `data-integrity incident` | [Incidents](incidents.md) |
| `blocks cannot end by themselves` | [A block that does not end](blocks.md#held) |
| `a cell's call failed` | the full text of an error that the cell sees in short only |

## Commands of the provider { #commands }

There is no shell in the images. Run the commands in the pod of the provider. This page and the next ones call it `cephctl`:

```sh
cephctl() {
  local group=$1 verb=$2; shift 2
  kubectl --context central -n ectobase-providers exec deploy/ceph-volumeprovider-ceph-a -- \
    ectobase-ceph-volumeprovider "$group" "$verb" \
    --ceph-keyring=/etc/ceph/keyring --ceph-user=ectobase --ceph-pool=ectobase "$@"
}
cephctl fence list
```

Set the names to those of your installation. With several pools add `--fence-record-pool` as in the pool's flags.

## Update { #update }

1. Read the notes of the [release](https://github.com/ectobase/ectobase-provider-ceph/releases).
2. Update the volumeprovider: `helm upgrade` with the same values. VMs run on. For the time of the change, new disks and
   authorizations wait.
3. Update the volumeplugin in each cell the same way. Its disks stay connected, and the new pod takes them over.

If the plugin ends at its start with `it is of another release of the plugin`, its record of this boot has another
format. Drain the host and restart it: after a restart the record begins anew.

**An update of Ceph** needs nothing here while it stays in version 20.2. During the update, blocks do not end while an OSD is
down. Live migration is off if a daemon does not run 20.2 as the provider starts.

**A renewed certificate** needs no restart, neither of the provider nor of the plugin.

## Remove a host { #remove-host }

Follow [Removing a host](https://ectobase.dev/operate/remove-host/#removing-a-host). Then take it out of
`volumeplugin.hosts` and upgrade the release. Its record at `/var/lib/ectobase/ceph-volumeplugin` stays on its disk. You may
delete it once the host was restarted or is out of use.

## Remove a pool or the provider { #remove }

1. Delete all Volumes of the pool, and wait until they are gone. The provider has to run for that.
2. Wait until `cephctl fence list` shows no obligation of the pool.
3. Take the pool out of `volumePools`, or uninstall the release. Then
   [delete the VolumePool](https://ectobase.dev/operate/change-providers/#removing-a-provider). The chart never deletes it.
4. Look for users that a crash left behind, and remove them:

    ```sh
    ceph auth ls | grep client.ectobase-fence-ask
    ceph auth rm client.ectobase-fence-ask.<pool ID>.<random>
    ```

5. Delete the user of the provider, and the pool in Ceph if nothing else needs it.

!!! danger "The pool with the fence record goes last"

    As long as another pool of the same Ceph cluster is in use, keep the pool of the record and
    `client.ectobase-fence-record`.

Never delete a VolumePool that has Volumes, to make it again. The new one counts as another installation.

## What stays, and who removes it { #cleanup }

A planned stop, move or deletion leaves no block and no user in Ceph. ectobase's page
[Clean up](https://ectobase.dev/operate/cleanup/) has the rest of the system.

**In Ceph:**

| What | Goes |
|---|---|
| block of a client that was cut off, with its user | by itself, [after about 3 to 4 hours](../how-it-works/fencing.md#end-of-a-block). With `end-fence-blocks: false` only by an operator |
| data of a deleted disk | over several tries, if it is large |
| record of a volume | with the volume. Never edit it. It keeps about 420 bytes for each host that ended without a clean end, and 40 to 80 for some others |
| snapshots that somebody made of a disk | every 10 minutes (`snapshot-reap-interval`), and at each change of the holder |
| user of an import | with the end of the import, or at the next try after a crash. Its block expires |
| user `client.ectobase-fence-ask.…` | after seconds. After a crash, with the next pass, up to 15 minutes later |
| history in the fence record | the last 100 releases, incidents and deletions stay |
| **open incident** | **only when an operator [closes it](incidents.md)** |
| **copy of a lost fence record**, `fence-obligations.<fsid>.lost-<time>` | **never.** You may delete it with `rados rm` once its incident is closed |
| fence record, and `client.ectobase-fence-record` | never. Do not delete them |

A volume that central no longer knows, for example after its database was restored from an old backup, stays in Ceph
until an operator removes it.

**On a host:**

| What | Goes |
|---|---|
| connected disk | when its VM ends, or with a restart of the host. One that the plugin has no record of is logged and left alone |
| the plugin's record of a disk, some hundred bytes | with the next restart of the host |

**In the provider's pod:** the files of an import that was interrupted go at the next start.
