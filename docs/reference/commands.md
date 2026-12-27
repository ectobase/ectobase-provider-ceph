---
title: "Commands"
description: "The programs of the provider, their flags, and the commands for an operator"
---

# Commands

The chart sets the flags from `volumePools[].flags`, `volumeprovider.flags` and `volumeplugin.flags`
([Chart values](chart.md)), and those with paths inside of its pods by itself.

## ectobase-ceph-volumeprovider

It runs in central and serves one VolumePool.

```text
--8<-- "docs/reference/ectobase-ceph-volumeprovider.txt"
```

### fence

For an operator, when [a block has to end](../operate/blocks.md) or after [an incident](../operate/incidents.md). The exit status is 3 if something
needs you.

```text
--8<-- "docs/reference/ectobase-ceph-volumeprovider-fence.txt"
```

### volume

For an operator, after [an incident](../operate/incidents.md#close).

```text
--8<-- "docs/reference/ectobase-ceph-volumeprovider-volume.txt"
```

### register

It names the provider's ServiceAccount in the VolumePool. The chart runs it as a Job.

```text
--8<-- "docs/reference/ectobase-ceph-volumeprovider-register.txt"
```

## ectobase-ceph-volumeplugin

It runs on each host and connects its disks.

```text
--8<-- "docs/reference/ectobase-ceph-volumeplugin.txt"
```
