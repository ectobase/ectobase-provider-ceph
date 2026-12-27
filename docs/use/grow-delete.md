---
title: "Grow and delete"
description: "Make a disk larger, move it to another VM, and delete it"
---

# Grow and delete a disk

A disk can grow or be deleted only while no VM has it. **A VM that is powered off still has its disks.**

## Grow a disk { #grow }

1. **Take the disk off its VM.** For a second disk, remove it from the Machine's list, also while the VM runs. Here it is
   the second entry, so its index is 1. In the guest, unmount it before:

    ```sh
    kubectl patch machine web --type=json -p '[{"op":"remove","path":"/spec/volumes/1"}]'
    ```

    The disk that the VM boots from cannot be removed. Delete the Machine instead, and keep its manifest. The Volume stays.

2. **Wait until nobody has it:** `HOLDER` is empty.

    ```sh
    kubectl get volume web-data
    ```

3. **Give it the new size**, and wait until Ceph has it. The class needs `allowExpansion: true`:

    ```sh
    kubectl patch volume web-data --type=merge -p '{"spec":{"size":"40Gi"}}'
    kubectl wait volume/web-data --for=jsonpath='{.status.capacity}'=40Gi --timeout=3m
    ```

4. **Give the disk back**: add it to the Machine again and power the VM off and on, or create the Machine again.
5. **In the guest**, grow the partition and the file system. The provider does not look into the disk.

If you change the size while a VM has the disk, the Volume says `Ready=False/Conflict` and "is mapped read-write". The VM runs
on. The disk grows by itself once the VM no longer has it.

A disk never shrinks. A smaller size is refused.

## Give a disk to another VM { #move }

Take it off the first VM as above, wait until `HOLDER` is empty, and name it in the other Machine. Both have to be in the
namespace of the Volume. If it stays with the first,
[A volume that another Machine has](https://ectobase.dev/operate/volumes/#a-volume-that-another-machine-has) says why.

## Delete a disk { #delete }

!!! danger "The data is gone, and nobody can bring it back"

    There are no snapshots, and nothing goes to a trash.

```sh
kubectl delete volume web-data
```

While a VM has the Volume, it stays with `Ready=False/InUse`, and goes once the VM lets it go. A large disk takes a while:
the provider deletes for 20 seconds at a time (`purge-budget`), and ectobase asks again until nothing is left.
