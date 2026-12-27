---
title: "Install both halves"
description: "The volumeprovider in central, the volumeplugin in the cell, and the class that users name"
---

# Install both halves

You have [prepared Ceph](ceph.md) and [the hosts](hosts.md). The commands call the contexts of the two clusters
`central` and `cell-a`, as ectobase's guide does. Run them in a checkout of this repository:

- With [images that you built](https://ectobase.dev/operate/install/#build-from-source), add
  `--set image.tag=<revision>` to each `helm` command.
- With a [release](https://github.com/ectobase/ectobase-provider-ceph/releases), use the chart
  `oci://ghcr.io/ectobase/charts/ectobase-provider-ceph --version <version>` in place of the directory.

## 1. The volumeprovider in central { #central }

1. **Give it its access to Ceph.** The keys in the Secrets have to be named `ceph.conf` and `keyring`:

    ```sh
    kubectl --context central -n ectobase-providers create secret generic ceph-conf \
      --from-file=ceph.conf=ceph.conf
    kubectl --context central -n ectobase-providers create secret generic ceph-keyring \
      --from-file=keyring=ceph.client.ectobase.keyring
    ```

2. **Write `ceph-central.yaml`:**

    ```yaml
    certManager:
      enabled: true
    volumePools:
      - name: ceph-a
        cephConfSecret: ceph-conf
        keyringSecret: ceph-keyring
        flags:
          pool: ceph-a                     # the VolumePool in ectobase, at most 37 characters
          provisioner: ceph.ectobase.dev   # what a VolumeClass names
          capacity: 1Ti                    # the most that all its volumes may take together
          ceph-pool: ectobase              # the pool in Ceph
          ceph-user: ectobase              # client.ectobase
          metrics-bind-address: ":8080"    # off by default, and you want the alerts
          # attachment-key-type: aes       # if the hosts' kernel cannot use aes256k
          # fence-record-pool: ectobase    # with several pools: the same for all of them
          # reachable-from: storage=ceph-a # if only the cells with this label reach the cluster
          # storage-cidr: [10.0.0.0/24]    # accept only addresses of the hosts in these networks
          # allowed-registry: [registry.example.com]   # see "Image imports"
    ```

    - `capacity` is what central counts with. Keep it below the quota of the pool in Ceph.
    - `certManager.enabled` lets cert-manager issue the certificate with which the provider reaches the cells. Central's
      installation has to have it on too. With a PKI of your own, leave it out and fill the Secret
      `ceph-volumeprovider-ceph-a-cells` first, as [the chart's values](../reference/chart.md) describe.
    - Private registries, and room for large images, are in [Image imports](../operate/imports.md).

3. **Install it**, in another namespace than `ectobase-providers`. The pods run there all the same:

    ```sh
    helm --kube-context central install ceph deploy/helm/ectobase-provider-ceph \
      -n ectobase-system -f ceph-central.yaml
    ```

    A job registers the provider on its VolumePool after each installation and upgrade, and makes the VolumePool if there
    is none.

4. **See that the pool is ready:**

    ```sh
    kubectl --context central wait volumepool/ceph-a --for=condition=Ready --timeout=5m
    ```

Each entry of `volumePools` gets a Deployment of its own, `<release>-volumeprovider-<name>`. Its `flags` go before
those in `volumeprovider.flags`, which count for all.

??? note "What you may need to read to install it"

    The chart looks whether everything is there, and stops with a message if not. For that you need the right to `get` the
    Namespace `kube-system`. In central also, in `ectobase-providers`, the Issuer `ectobase-provider-ca`, or without
    cert-manager the Secret `<release>-volumeprovider-<name>-cells` of each pool. In the cell also the Secret
    `ectobase-volumeplugin-<host>` of each host. Without that right `helm` ends with `forbidden`.

## 2. The volumeplugin in the cell { #cell }

1. **Write `ceph-cell.yaml`:**

    ```yaml
    volumeplugin:
      enabled: true
      hosts:                               # as in cell.hosts
        - {name: host-1, node: worker-1}
        - {name: host-2, node: worker-2}
      nodeSelector: {ectobase.dev/host: "true"}
      tolerations:
        - {key: ectobase.dev/host, operator: Exists, effect: NoSchedule}
      # flags:
      #   device-group: "64055"            # the group of the VMs' processes, if they do not run as root
    ```

2. **Install it** in the namespace of the cell's release, where the hosts' certificates are:

    ```sh
    helm --kube-context cell-a install ceph-hosts deploy/helm/ectobase-provider-ceph \
      -n ectobase-system -f ceph-cell.yaml
    ```

3. **See that each host's pod is ready:**

    ```sh
    kubectl --context cell-a -n ectobase-system rollout status deployment/ceph-hosts-volumeplugin-host-1
    ```

    ectobase's guide shows how [central and the hosts see the provider](https://ectobase.dev/operate/providers/#check-both-sides).

A new host needs an entry in `hosts` and an upgrade of this release, and nothing at the provider in central.

## 3. The class { #class }

Users name it in their Volumes:

```sh
kubectl --context central apply -f - <<EOF
apiVersion: storage.ectobase.dev/v1alpha1
kind: VolumeClass
metadata:
  name: ceph
spec:
  provisioner: ceph.ectobase.dev
  allowExpansion: true
  liveMigration: true
EOF
```

- `provisioner` is that of the pool's flags. Every pool with it can take the Volumes of the class. For a class with a
  pool of its own, give that pool another `provisioner`.
- `allowExpansion` lets users [grow a disk](../use/grow-delete.md#grow).
- `liveMigration` only allows it. It is off until you [turn it on](../operate/live-migration.md).
- `parameters` have no effect with this provider.

Now [make a VM with a disk](../use/index.md).

## Limit what the provider can reach { #egress }

By default the volumeprovider can connect to anything. With `egressPolicy` the chart makes a NetworkPolicy that allows only
what you list. That has to be all that it needs: DNS, central's kube-apiserver, the APIs of the cells, Ceph's
monitors and OSDs, and the registries of the images.

```yaml
egressPolicy:
  enabled: true
  others:
    - to:
        - ipBlock: {cidr: 10.0.0.0/16}     # central, the cells and Ceph
    - to:
        - ipBlock: {cidr: 192.0.2.10/32}   # the registry
      ports: [{port: 443}]
    - to:
        - namespaceSelector: {}
      ports: [{port: 53, protocol: UDP}, {port: 53, protocol: TCP}]
```
