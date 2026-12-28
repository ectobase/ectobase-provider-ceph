---
title: "Prepare the hosts"
description: "Kernel, network and rights that a host needs to use disks in Ceph"
---

# Prepare the hosts

The volumeplugin connects each disk with the kernel's own RBD client. It needs little of a host, and the chart brings
most of it.

1. **The kernel** can use the keys of your Ceph cluster. [The table](ceph.md#keys) says which can.

    ```sh
    uname -r
    ```

2. **The modules `rbd` and `dm_mod`** exist. The chart loads them. On NixOS, or if the host shall load them at boot, see
   [below](#modules).

3. **The network.** The host reaches the monitors and all OSDs of Ceph from its storage addresses, **without a NAT**
   between them. These are the `storageAddresses` of the host in
   [the values of the cell](https://ectobase.dev/operate/cell/#installing-a-cell). The key of a disk works only from
   there: if the addresses are wrong or missing, the VM waits.

4. **The certificate of the host's volume plugin.** With it the host signs that it let go of a disk. It is in the Secret
   `ectobase-volumeplugin-<host>`. With `certManager.enabled` the cell's chart makes it. Otherwise
   [your PKI](https://ectobase.dev/operate/cell/#certificates) does.

    !!! danger "Let nothing else read this key"

        Whoever has it can say that the host let go of its disks. Another VM could then write to them at the same time.

5. **The hypervisor may open the disks.** If the VMs' processes do not run as root, find their group. It becomes
   `device-group` in [the values](helm.md#cell). Without it the devices belong to root alone.

6. **The host keeps off what is on the disks.** The plugin installs a udev rule for that. If the host uses LVM itself, or
   starts volume groups without udev, read [what the rule does not cover](#udev).

Nothing else: the chart runs the plugin as a privileged pod in the host's network, with the host's `/dev`, `/sys`,
`/run/ectobase` and `/run/udev`. It needs that to connect disks. What it knows is in `/var/lib/ectobase/ceph-volumeplugin` on the host.

!!! danger "Never delete or restore that directory while the host runs"

    The plugin then no longer knows which disks are in use. It connects none until the host was restarted
    ([The plugin lost its state](../operate/troubleshoot.md#lost-state)).

## Load the modules yourself { #modules }

An init container runs `modprobe` with the host's modules, unless they are loaded already. On NixOS the modules are at
another place. Choose one:

=== "NixOS, by the chart"

    ```yaml
    volumeplugin:
      modulesPath: /run/booted-system/kernel-modules/lib/modules
      hostNixStore: true
    ```

=== "At boot"

    Load them on the host, on NixOS with `boot.kernelModules = [ "rbd" "dm_mod" ];`, elsewhere with a file in
    `/etc/modules-load.d`. Then leave out the init container:

    ```yaml
    volumeplugin:
      loadModules: false
    ```

## Keep the host off the disks { #udev }

A host looks at each new disk, and many start a volume group or a RAID as soon as they find one. But what is on these disks belongs
to the guests. If the host starts it too:

- it has the disk open, so it never lets go of it. The VM cannot move, and its old host needs a [Fence](../how-it-works/fencing.md);
- it may write to the disk while the guest does, and damage what is there.

So the plugin installs
[a udev rule](https://github.com/ectobase/ectobase-provider-ceph/blob/main/deploy/udev/59-ectobase-disks.rules) each time it
starts, before it connects a disk: `/run/udev/rules.d/59-ectobase-disks.rules`. With it udev leaves the disks alone. The file is
gone after a restart of the host, until the plugin starts again. The plugin logs whether it installed the rule. If it could not,
it logs an error and works on without it.

- **To use a rule of your own**, put a file of the same name in `/etc/udev/rules.d`. udev then reads only yours.
- **Disks that were connected before the rule came**, by an older plugin, stay as they are. The rule counts from the next time
  that udev looks at them. What the host has started already runs until the VM is over.

What the rule covers depends on the host:

| Host | A guest's RAID | A guest's volume group |
|---|---|---|
| with systemd's udev, as most distributions | should not be started, as `mdadm` does not learn from udev what is on a disk. Not tested | not started. We test this with LVM on NixOS |
| without udev, or with a program that looks for them without udev | the rule does nothing there. It depends on that program | the same |

**What the host puts on a disk all the same** is removed when the VM is over, before the plugin lets go of the disk: a device for each
partition, or a volume group. Only the device goes, not what is on the disk. The plugin removes it only if:

- it is of device-mapper, so not a RAID of `mdadm`;
- nobody has it open, so it is not mounted;
- it only passes requests on, as partitions and plain or striped volumes of LVM do. A cache, a RAID, a thin pool or a snapshot of
  LVM may write to the disk when it is removed, over what the guest wrote;
- it is on this disk alone. A guest can write on its disk that a volume group goes on on a disk of the host.

Else it stays, and so does the disk. [The plugin's log names what holds it](../operate/troubleshoot.md#stuck-device).

**This frees the disk, but does not protect what is on it.** A host that starts a guest's cache, for example, can damage the guest's
data by itself: Linux writes the cache's metadata when any program on the host asks for its state, as `dmsetup status` does. The
plugin cannot prevent that. Only a host that does not start such things is safe: with udev the rule sees to that, and with LVM
on the host the filter below.

!!! warning "Talos 1.15"

    Talos starts the guests' volume groups itself, without udev, and makes a device for each partition. A disk can stay in use
    because of that. We have not tried it again since the plugin removes such devices.

**If you use LVM on the host yourself**, exclude the disks in `/etc/lvm/lvm.conf` too. The rule does not stop commands like
`vgchange -ay`, which look at every disk:

```
devices {
    global_filter = [ "r|^/dev/rbd|", "r|^/dev/mapper/ectobase-|" ]
}
```

If you have a `global_filter` already, add the two entries at its start.

## Good to know

- **`debugfs` at `/sys/kernel/debug`** should be mounted, as most distributions do. The plugin reads there whether a client of
  a disk is left. Without it, a disk whose connection failed half way may need a [Fence](../how-it-works/fencing.md).
- **`/dev` should be the host's devtmpfs.** If it is not, as in a kind node, the plugin makes and removes the device files
  itself.
- **A udev rule of your distribution** may change the group of the devices back. The plugin sets it at each connection, and
  that lasts as far as we saw. If yours does not, install
  [this rule](https://github.com/ectobase/ectobase-provider-ceph/blob/main/deploy/udev/60-ectobase-rbd.rules) with your
  group in it, but only together with `device-group`.
