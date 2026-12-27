---
title: "Use"
description: "A VM with a disk in Ceph: the Volume, the Machine, and a second disk"
---

# Use a disk

This page makes a VM whose disk is in Ceph. The operator has made the class `ceph`
([Install](../install/helm.md#class)). All commands go to central.

## Make a VM with a disk { #make }

1. **Publish the image** of the disk as an [ectobase disk artifact](https://ectobase.dev/providers/disk-artifact/), raw or
   qcow2, in a registry that the provider can reach.

2. **Make the Volume and the Machine**, both in your namespace. The class `small` and the network are those of
   [The first Machine](https://ectobase.dev/operate/first-machine/#create-the-vm):

    ```yaml
    apiVersion: storage.ectobase.dev/v1alpha1
    kind: Volume
    metadata:
      name: web-root
      namespace: default
    spec:
      volumeClassRef: {name: ceph}
      size: 10Gi                    # at least the size of the disk in the image
      source:
        image:
          reference: registry.example.com/disks/ubuntu:24.04
          # pullSecretRef: {name: regcred}   # for a private registry
    ---
    apiVersion: compute.ectobase.dev/v1alpha1
    kind: Machine
    metadata:
      name: web
      namespace: default
    spec:
      power: "On"
      machineClassRef: {name: small}
      interfaces:
        - name: net0
          attachment:
            className: evpn
            ref: {apiGroup: evpn.ectobase.dev, kind: Network, name: demo}
      volumes:                      # the VM boots from the first
        - name: root
          volumeRef: {name: web-root}
    ```

3. **Wait until it runs.** The import of the image takes most of the time:

    ```sh
    kubectl wait volume/web-root --for=condition=Ready --timeout=10m
    kubectl wait machine/web --for=jsonpath='{.status.state}'=Running --timeout=5m
    ```

If the Volume or the VM waits, its message says for what.
[When something is wrong](../operate/troubleshoot.md) explains it.

## A private registry { #private-registry }

Make a Secret of the type `kubernetes.io/dockerconfigjson` in the namespace of the Volume, and name it in `pullSecretRef`.
The operator has to [allow the provider to read it](../operate/imports.md#pull-secrets). You can correct the name later:
the Secret is read at each try.

## An empty second disk { #second-disk }

Leave out `source`, and the disk is empty:

```yaml
apiVersion: storage.ectobase.dev/v1alpha1
kind: Volume
metadata:
  name: web-data
  namespace: default
spec:
  volumeClassRef: {name: ceph}
  size: 20Gi
```

Add it to the Machine, and power the VM off and on. A VM that runs gets no new disk:

```sh
kubectl patch machine web --type=json \
  -p '[{"op":"add","path":"/spec/volumes/-","value":{"name":"data","volumeRef":{"name":"web-data"}}}]'
```

The guest then has to make a file system on it, once.

## What to know { #know }

- **The image is read once**, when the Volume is made. If its tag moves later, the disk does not change.
- **One Machine at a time has a Volume.** `kubectl get volumes` shows it as `HOLDER`. It keeps the Volume while it is
  powered off.
- **A disk outlives its VM.** Delete the Machine, make another one with the same Volume, and the data is there.
- **After a crash of the host** the disk has everything that the guest had flushed. If the Volume says
  `LastWritesMissing`, more may be missing:
  [what to do then](https://ectobase.dev/operate/machines/#a-host-that-is-not-sure-of-the-last-writes).
- **There is no encryption at rest from this provider.** To be independent of the operator, encrypt the disk in the guest,
  for example with LUKS.

To make the disk larger or to delete it, see [Grow and delete](grow-delete.md).
