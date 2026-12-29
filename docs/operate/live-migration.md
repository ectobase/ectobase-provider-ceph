---
title: "Live migration"
description: "Let VMs move to another host without a stop: what it needs, how to turn it on, and what can go wrong with the disk"
---

# Live migration

A live migration moves a VM to another host while it runs. The guest stops only for a moment. The disk is in Ceph, so its data
does not move: only the right to write to it does.

!!! warning "Experimental"

    It is off by default. It was tested on Linux 6.18 with a guest that writes while it moves between three hosts, and with crashes of the provider
    and the plugin in the middle, all on one kernel. It was not tested with a kernel for each host, with a network that fails, or under load.

## Turn it on { #turn-on }

1. **Check the versions.** All daemons of Ceph run 20.2, or the provider does not offer it:

    ```sh
    ceph versions
    ```

2. **Set the flag** for the pool in the [values of the volumeprovider](../install/helm.md#central), and upgrade the release:

    ```yaml
    volumePools:
      - name: ceph-a
        flags:
          experimental-volume-writer-handoff: true
    ```

3. **Allow it in the class**: `liveMigration: true` ([The class](../install/helm.md#class)).

4. **Turn it on in ectobase**, with a hypervisor that can do it. It has to finish all requests to the disk
   before the switch:
   [Live migration](https://ectobase.dev/operate/live-migration/#turn-it-on).

See that it worked: the log of the provider has `advertising the writer handoff`, and the VolumePool has the capability
`writer-handoff`. If the log says `not advertising the writer handoff`, a daemon runs another version. The provider looks
only when it starts.

The flag counts for new and old disks. The hosts need nothing more than for any Ceph disk.

## What happens with the disk { #steps }

1. The new host connects the disk, and can only read it.
2. The guest is paused.
3. The old host flushes the disk, lets go of it and signs that.
4. The provider gives the new host the right to write.
5. The guest goes on there.

At no time can both write.

## If it does not go well { #failures }

| What happens | Then |
|---|---|
| it fails before the old host let go | the VM goes on at the old host. No Fence is needed, also if the new host is lost |
| the old host does not let go within 5 seconds of the pause (`handover-deadline`) | it is cut off with a [Fence](../how-it-works/fencing.md), and the new host goes on. The block stays for some hours, as after a lost host |
| it fails after the old host let go | the VM starts again from its disk, as after a crash |
| the provider or a plugin crashes in the middle | the step is repeated, and the migration goes on |

A larger `handover-deadline` makes a Fence less likely and the pause longer. It never decides who may write: the new host waits
for the old one or for its Fence in any case.

With many disks the guest stands still longer. If one of the two hosts needs more than 100 ms for a disk, the log of its volumeplugin has
`how long the call took`, with the time of each step, and how often the kernel said that the device is in use (`busy`). `Unstage` is the old
host letting go, `Promote` the new one taking over. With `--log-level=debug` the log has every call.

ectobase's page [Live migration](https://ectobase.dev/operate/live-migration/) has the rest: how to start one, and what
its messages mean.
