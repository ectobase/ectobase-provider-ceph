---
title: "Incidents"
description: "Somebody removed a block, or the fence record is lost: what is refused, how to check the data, and how to go on"
---

# Incidents

An incident means that a client which was cut off **may have written to a disk** that another VM had by then. The provider
cannot know whether it did. So it gives out no new disks of the pool until an operator has looked.

There are two causes: somebody removed a [block](../how-it-works/fencing.md) from Ceph's blocklist, or the
[fence record](../how-it-works/fencing.md#record) is lost. The commands use [`cephctl`](index.md#commands).

## How it looks { #look }

- `ectobase_ceph_fence_integrity_healthy` is 0, or `ectobase_ceph_volume_integrity_unresolved` is above 0.
- VMs that run go on. New ones wait, and so does a VM that moves or restarts elsewhere. They have the reason `IntegrityIncident`.
- The log of the provider has `data-integrity incident <ID>`.
- The VolumePool has Events with the reason `FenceEntryLost` or `FenceIntegrityUnhealthy`. They are in the namespace `default`
  of central.
- `cephctl fence incidents` lists it, and ends with the exit status 3.

`cephctl fence incidents` also says which case it is: a kind `missing` or `shortened` is [a block that was
removed](#close). `FenceRecordLost` is [the lost record](#lost-record).

## A block was removed { #close }

The provider has put the block back already. One that somebody replaced by a shorter one stays until it runs out, and is added
again then.

1. **See what is affected**, and stop the VMs of these volumes:

    ```sh
    cephctl fence incidents
    cephctl volume integrity
    ```

2. **Find out who removed the block, and when.** Look for `osd blocklist rm` or `clear` in the audit log of Ceph's monitors.
   Prevent that it happens again.

3. **Confirm that the old client is cut off again.** This is refused until Ceph has the block:

    ```sh
    cephctl fence acknowledge --incident=<ID> --note='<how you checked it, and who>'
    ```

    The other volumes of the pool can be used again from now on.

4. **Check the data of each affected volume**: the file system, and the application. If in doubt, restore a backup.

5. **Release each volume** once you trust its data:

    ```sh
    cephctl volume resolve-integrity --incident=<ID> --volume=<volume> \
      --by='<who>' --note='<what you checked, and the result>'
    ```

    You can repeat `--volume`. A volume with more than one incident needs this for each.

See that it worked: `cephctl fence incidents` and `cephctl volume integrity` end with the exit status 0.

If you do not need the data, delete the Volume instead. The provider lifts its restriction once nothing of its image is left
in Ceph. `volume integrity` then shows it as `Deleted`.

While an incident is open, the provider also takes back every key that a host got and does not use yet. The host gets
another one afterwards.

## The fence record is lost { #lost-record }

Somebody deleted or overwrote the record, or Ceph lost it. Now nobody knows which clients are cut off. Every Fence
fails, and no host gets a disk of **any** pool of this Ceph cluster. The provider never makes a new record by itself.

1. **Start no new VMs** on the pools of this Ceph cluster. Leave alone those that run.

2. **Find out what happened** to the record. `<fsid>` is what `ceph fsid` prints:

    ```sh
    rados -p <pool of the record> -N _ectobase-system stat fence-obligations.<fsid>
    ```

    Look at the logs of the monitors and OSDs too. If you have an older copy of the object, keep it: an entry that it names and that
    `ceph osd blocklist ls` does not have was not in effect.

3. **Make sure that every old client is really off.** Go through each Host that is lost and each VM that is being recovered or moved.
   Its old host has to be turned off or cut from the network, or its device has to be gone. If in doubt, turn the host off. The lost
   record cannot tell you which blocks were in effect.

4. **Make a new record:**

    ```sh
    cephctl fence reestablish-record --note='<what was lost, what you checked, and who>'
    ```

    It takes over every block that Ceph has until 2106, keeps what was left of the old record in
    `fence-obligations.<fsid>.lost-<time>`, and opens an incident that affects **every volume of every pool**. The command is
    refused while the record is fine.

5. **Confirm** once step 3 is done for all of them:

    ```sh
    cephctl fence acknowledge --incident=<ID> --note='<how you checked it, and who>'
    ```

6. **Check the data of each volume and release it**, as in the [steps 4 and 5 above](#close). Begin with those that were recovered or
   moved while the record was lost. Use the flags of the volume's own pool. `volume integrity` lists those that are left.

7. **End the blocks that were taken over.** They have the holder `recovered` and never end by themselves, as nobody knows whose
   they are. Their Fences stay until then, and have the command in their message. You need
   [evidence](blocks.md#release), `rebooted` or `physically-fenced`. Without any you can only [force it](blocks.md#force).

!!! danger "Do not write or delete the record by hand, nor `client.ectobase-fence-record`"

    If both are gone, a provider begins with an empty record as in a new cluster. Nobody then sees that anything was lost.
