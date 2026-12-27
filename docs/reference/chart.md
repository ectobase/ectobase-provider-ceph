---
title: "Chart values"
description: "Every value of the provider's Helm chart, with its default"
---

# Chart values

The chart [`ectobase-provider-ceph`](https://github.com/ectobase/ectobase-provider-ceph/tree/main/deploy/helm/ectobase-provider-ceph)
installs the volumeprovider in central and the volumeplugin in a cell. Both are off by default: a pool in `volumePools` turns the first one on,
`volumeplugin.enabled` the second. [Commands](commands.md) explains the flags.

This is its `values.yaml`:

```yaml
--8<-- "deploy/helm/ectobase-provider-ceph/values.yaml"
```
