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

Nothing else: the chart runs the plugin as a privileged pod in the host's network, with the host's `/dev`, `/sys` and
`/run/ectobase`. It needs that to connect disks. What it knows is in `/var/lib/ectobase/ceph-volumeplugin` on the host.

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

## Good to know

- **`debugfs` at `/sys/kernel/debug`** should be mounted, as most distributions do. The plugin reads there whether a client of
  a disk is left. Without it, a disk whose connection failed half way may need a [Fence](../how-it-works/fencing.md).
- **`/dev` should be the host's devtmpfs.** If it is not, as in a kind node, the plugin makes and removes the device files
  itself.
- **A udev rule of your distribution** may change the group of the devices back. The plugin sets it at each connection, and
  that lasts as far as we saw. If yours does not, install
  [this rule](https://github.com/ectobase/ectobase-provider-ceph/blob/main/deploy/udev/60-ectobase-rbd.rules) with your
  group in it, but only together with `device-group`.
