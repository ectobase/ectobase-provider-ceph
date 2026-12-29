---
title: "Install without the chart"
description: "The volumeplugin as a systemd unit, and the volumeprovider with a registration by hand"
---

# Install without the chart

You need this only if a half of the provider does not run in Kubernetes. [Prepare Ceph](ceph.md) and
[the hosts](hosts.md) first. You can mix: the chart for one half, this page for the other.

## The volumeplugin with systemd { #systemd }

1. Install the program `ectobase-ceph-volumeplugin` on the host. `make binaries` builds it.
2. Put the certificate of the host's volume plugin and its key at `/etc/ectobase/volumeplugin/tls.crt` and `tls.key`.
   Only root may read the key.
3. Take [the example unit](https://github.com/ectobase/ectobase-provider-ceph/blob/main/deploy/systemd/ectobase-ceph-volumeplugin.service).
   It loads the modules, and runs the plugin as root. Add `--device-group=<group>` if the VMs' processes do not run as root.
4. Start it beside the computelet, which runs as root too. The computelet finds the plugin by its socket in
   `/run/ectobase/plugins` (`--plugin-dir`). Nothing but the sockets of plugins may be in that directory.

A stop or restart of the unit leaves the disks connected. The next start finds them again.

## The volumeprovider { #volumeprovider }

It needs `qemu-img` with the driver `rbd`, and `prlimit` from util-linux. In central's cluster:

1. Make a ServiceAccount in the namespace `ectobase-providers`.
2. Bind it to the ClusterRole `ectobase-volume-provider`, which central's chart makes, and give it `get`, `update`, `patch`
   and `create` on its two Leases:

    | Lease | Namespace |
    |---|---|
    | `volume-pool.<pool>` | `--provider-lease-namespace`, by default `ectobase-system` |
    | `volumeprovider-<pool>.storage.ectobase.dev` | `--leader-election-namespace`, by default `ectobase-providers` |

3. Make an empty ConfigMap in `ectobase-providers` for the cells that the provider knows. Let it `get` and `update` that
   one, and give it as `--known-cells-configmap`. Mount it, or keep a copy as files, at `--known-cells`.
4. Issue the certificate for the cells, of [the providers' CA](https://ectobase.dev/operate/certificates/#the-providers-ca):
   CN `system:provider:volumepool/<pool>`, O `ectobase:cell-providers`. Its directory is `--cell-certificate-dir`.
5. Register the provider, as an operator. This makes the VolumePool if there is none:

    ```sh
    ectobase-ceph-volumeprovider register --pool=ceph-a --service-account=<name>
    ```

    Never let the provider do this itself, or anybody in `ectobase-providers`.

6. Start it with a kubeconfig of the ServiceAccount (`--kubeconfig`) and the [flags](../reference/commands.md) that the usage
   names. Neither Ceph nor central has to be reachable at the start: the provider is ready once Ceph is.

`qemu-img` reads images that users bring. Run the provider as a user of its own, or in a sandbox, for example with `DynamicUser=` and
`ProtectSystem=` of systemd.

If you run two for one pool, give each its own `--state-dir`. One of them is active, chosen by a Lease.

A ServiceAccount that was deleted and made anew is another identity: register it again. While the registration is missing
or wrong, the log says `checking the pool's registration in central` every 30 seconds, and central takes nothing from
the provider. It serves the cells all the same.

The Kubernetes API server under central has to forward the UID of a user
([what central needs](https://ectobase.dev/operate/central/#central-requirements)).
