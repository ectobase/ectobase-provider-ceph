---
title: "Image imports"
description: "Private registries, which registries are allowed, room for large images, and slow downloads"
---

# Image imports

A Volume with a `source` is filled from an image. The volumeprovider in central downloads it. This page is about what you
have to set for that.

The settings go into the values of the volumeprovider. Its flags are under `flags` of the pool, or under
`volumeprovider.flags` for all pools.

## Private registries { #pull-secrets }

The provider reads the pull Secret that a Volume names, in the namespace of that Volume. At first it may read none.
There are two ways to allow it.

**With each namespace.** Whoever makes the namespace of a tenant, such as the layer in front of ectobase, also binds the
role that the chart made. Nothing changes at the provider:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: ceph-pull-secrets
  namespace: team-a
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: ceph-volumeprovider-secrets       # <release>-volumeprovider-secrets
subjects:
  - kind: ServiceAccount
    name: ceph-volumeprovider-ceph-a      # <release>-volumeprovider-<pool>, one for each pool
    namespace: ectobase-providers
```

**With a list**, if there are few namespaces and they rarely change:

```yaml
volumeprovider:
  secretNamespaces: [team-a, team-b]
```

A Volume in another namespace waits with `SourcePullFailed` and "the provider may not read it", and goes on once the right
is there.

!!! danger "Never allow it in all namespaces"

    A ClusterRoleBinding of this role also opens the Secrets of central, with the key of the providers' CA. Whoever takes
    over the provider could then be any provider in any cell.

The credentials are never stored in Ceph or logged.

## Which registries { #registries }

!!! warning "A user decides what the provider downloads"

    Without a limit, a user can name an address inside your network, and the provider connects to it. Set at
    least one of these.

- **`allowed-registry`** lists the hosts that it may reach. Name also those of the tokens and blobs that a registry
  sends it to:

    ```yaml
    volumeprovider:
      flags:
        allowed-registry: [registry.example.com, auth.example.com, blobs.example.com]
    ```

- **[`egressPolicy`](../install/helm.md#egress)** limits the network of the pod. Do not let it reach services inside of
  the cluster, or the metadata service of a cloud.

The message of a Volume never has what the other side answered. It is in the log of the provider.

## Room for qcow2 images { #scratch }

A qcow2 image is written to a file first, one for each import that runs. For a volume of 100 GiB it needs up to 106.3 GiB: the size,
a sixteenth of it, and 64 MiB. By default this is on the disk of the node. For large images give it a volume of its own:

```yaml
volumeprovider:
  stateVolume:
    ephemeral:
      volumeClaimTemplate:
        spec:
          accessModes: [ReadWriteOnce]
          resources: {requests: {storage: 500Gi}}
```

A raw image needs no such room. The memory limit of the pod (`volumeprovider.resources`) counts for all imports together.

## Slow, large and many images { #limits }

| Flag | Default | What it does |
|---|---|---|
| `max-concurrent-imports` | 4 | how many run at once. The others wait |
| `import-timeout` | 6h | how long one try may take |
| `max-import-attempts` | 5 | after so many the Volume is `Failed` |
| `import-retry-backoff` | 30s | the wait before the next try. It doubles each time |
| `import-min-throughput` | 1048576 | the bytes per second that a download must have on average, counted over `import-throughput-window` (1m) after the first minute (`import-throughput-grace`) |
| `registry-idle-timeout` | 2m | how long a download may stand still |

There is no fair share between users: one with many images can fill all places. A registry that sends just fast
enough holds a place for up to 6 hours in each of 5 tries. If that happens, lower `import-timeout` or raise `import-min-throughput`.

## What ends an import { #failures }

| `Ready` of the Volume | Cause | What to do |
|---|---|---|
| `Importing` | it runs, waits for a place, or waits for the next try | wait. The provider's log says why a try failed |
| `SourceTooLarge`, `Failed` | the image does not fit into the Volume | make a new Volume with more `size` |
| `SourceRejected`, `Failed` | the image was read, and is not a good disk: damaged, encrypted, with a backing file, or not the size it says | make a new image and a new Volume |
| `SourcePullFailed`, `Failed` | the registry refuses it, there is no such image, it is not a [disk artifact](https://ectobase.dev/providers/disk-artifact/), the registry is not allowed, or all tries failed | correct that, and make a new Volume |
| `SourcePullFailed`, not `Failed` | the pull Secret is missing or may not be read | [allow it](#pull-secrets), or make the Secret. It goes on by itself |

A Volume that is `Failed` stays so. If the provider restarts during an import, that import begins anew, with the same image even if its tag
has moved.

A Volume cannot be deleted in the first 30 seconds after a crash of the provider during its import. It says `InUse` and goes
by itself.
