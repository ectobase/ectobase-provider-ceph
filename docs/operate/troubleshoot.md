---
title: "When something is wrong"
description: "What you see, why, and what to do"
---

# When something is wrong

Find what you see. Three places have the reason: the message of the Volume or Machine, the log of the volumeprovider in central,
and the log of the volumeplugin on the host. A user and a cell see the errors of Ceph only in short. The provider's log has them in full,
at `a cell's call failed`.

```sh
kubectl --context central -n ectobase-providers logs deploy/ceph-volumeprovider-ceph-a
kubectl --context cell-a -n ectobase-system logs deploy/ceph-hosts-volumeplugin-host-1
```

| You see | Look at |
|---|---|
| the VolumePool is not Ready, or the provider does not start | [The pool](#pool) |
| the Volume is not Ready | [The Volume](#volume) |
| the VM waits for its disk | [The VM does not get its disk](#authorize) |
| the VM waits, and the plugin's log has `staging …` | [The host cannot connect the disk](#stage) |
| the VM does not leave its old host | [A disk that the host cannot let go of](#stuck-device) |
| I/O errors in a guest | [I/O errors](#io-errors) |
| a Fence that fails or stays | [Fences](#fence-fails) |
| `IntegrityIncident` or `INTEGRITY_INCIDENT` | [Incidents](incidents.md) |

## The pool { #pool }

| Message or log | Cause | What to do |
|---|---|---|
| `helm` ends with `forbidden` | you may not read what the chart checks | [the rights that it needs](../install/helm.md#central) |
| `helm` says that an Issuer or a Secret is missing | the certificate for the cells or for a host is not there | install central with `certManager.enabled`, or fill the Secret first |
| `checking the pool's registration in central` | the VolumePool is missing, or names another ServiceAccount | look at the Job `<release>-register-<name>`. `helm upgrade` runs it again |
| the pod is not Ready from its start, `connecting to Ceph` | wrong `ceph.conf` or keyring, or no way to the monitors | check the Secrets and the network. The provider tries again by itself, also with a Secret that you corrected (about a minute later) |
| the same, and it names another `fence-record-pool` | the record of this Ceph cluster is in that pool | set [the pool that it names](../install/ceph.md#several-pools) |
| the pod is not Ready, but runs | Ceph does not answer | look at Ceph. The provider goes on by itself |
| `blocklisted` errors of the provider itself | somebody put the provider on the blocklist | nothing. It connects anew as another client |
| hosts are not Ready: `ProviderUnavailable` | the provider reaches no monitors, or cannot read the fence record | the same |
| hosts are not Ready: `ClientAddresses` | monitors have both IPv4 and IPv6 addresses, or something real has an address in `client-range` | the message says which. A provider without any volume yet does not even get Ready. See [the monitors](../install/ceph.md#monitors) |
| hosts are not Ready: `FenceObligationLimit` | too many Fences of the cell cannot finish | [A cell that reached its limit](#limit) |
| central has no news of the provider, but its pod is Ready | the provider does not reach central: `the connection ended` or `the API does not answer` in its log | check the way to central. The cells are served all the same |

[The provider's readiness](https://ectobase.dev/operate/providers/#provider-readiness-and-placement) explains how ectobase uses it.

## The Volume { #volume }

| `Ready` of the Volume | Cause | What to do |
|---|---|---|
| `Importing`, `SourceTooLarge`, `SourceRejected`, `SourcePullFailed` | the import | [What ends an import](imports.md#failures) |
| `Conflict`, "is mapped read-write" | you made it larger while a VM has it | [take it off the VM](../use/grow-delete.md#grow). The VM runs on |
| `Invalid`, "does not allow expansion" | the class does not allow it | the operator sets `allowExpansion`. The size cannot be set back |
| `InUse` while it is deleted | a VM has it, or an import of a provider that crashed | wait, or delete the Machine |
| none, and it waits | no pool has room or fits the class | compare `capacity` of the pool with the sum of its Volumes, and `provisioner` with the class |
| it is being deleted for long | its data is large | wait. If nothing moves: [A Volume that cannot be deleted](https://ectobase.dev/operate/volumes/#a-volume-that-cannot-be-deleted) |

## The VM does not get its disk { #authorize }

The Machine has `VolumesAuthorized=False` with one of these reasons. The provider refuses to give its host a key, and mostly that ends by itself. The
log of the provider has the same reason in capitals, such as `RELEASE_REQUIRED`.

| Reason | Cause | What to do |
|---|---|---|
| `ReleaseRequired`, `PreviousBindingNotRevoked` | the disk's last host did not let go yet, or what it signed does not count. The message says why | mostly wait. [If the last host does not let go](https://ectobase.dev/operate/volumes/#a-volume-that-its-last-host-did-not-let-go-of) |
| `ReleaseUnsure` | the last host let go, but writes may be missing | [ectobase recovers the VM, or you do](https://ectobase.dev/operate/machines/#a-host-that-is-not-sure-of-the-last-writes) |
| `IntegrityIncident` | an incident is open | [Incidents](incidents.md) |
| `ProviderNotReady` | the key cannot be made. The log says why: the host has no storage address, [its type is not allowed](#key-type), or the cell [reached its limit](#limit) | correct it. The provider tries again |
| "reports no storage address" | the cell does not know the addresses of the host, or `storage-cidr` leaves them out | set `storageAddresses` in [the cell's values](https://ectobase.dev/operate/cell/#installing-a-cell) |
| `StaleBindingRevision`, `BindingRevisionConflict`, `StaleHostIncarnation` | the call was about an older host or an older start of it | mostly nothing. If it stays, [order the recovery](https://ectobase.dev/operate/machines/#order-the-recovery-of-an-epoch) |

If the log has `no release statement of its hosts counts`, the cell does not publish its CA, or two cells have the same. Its disks then leave
a host only by a Fence. See [the cell's certificates](https://ectobase.dev/operate/cell/#certificates).

## The host cannot connect the disk { #stage }

| Log of the volumeplugin | Cause | What to do |
|---|---|---|
| `the kernel cannot use the key` | the kernel does not know keys of the type `aes256k` | [A key of the wrong type](#key-type) |
| `another client holds the image's exclusive lock` | the last host still has the disk, or died with the lock | wait. Letting go or a Fence frees it. Do not break the lock by hand |
| `names no msgr2 monitor` | the monitors have only `v1` addresses | give them [`v2` addresses](../install/ceph.md#monitors) |
| `mapping … ` with a timeout | no way to the monitors or OSDs, or a NAT between them | check the network from the host. The [addresses](../install/hosts.md) have to be those that Ceph sees |
| `the kernel cannot map the image` | the image has a feature that the kernel lacks. The provider makes none such | see who changed the image |
| the VM's process may not open the device | its group is not that of the device | set [`device-group`](../install/hosts.md) |
| `another plugin has the state directory` | the old pod still runs | wait for its end |
| it ends with `is of another release of the plugin` | its record is of another version | drain and restart the host |
| not Ready, and no disk is connected | [the plugin lost its state](#lost-state) | below |

### A key of the wrong type { #key-type }

The VM waits, and the plugin says `the kernel cannot use the key`, or the kernel's log has `libceph: secret too big 32`. The kernel is
too old for the keys of Ceph 20.

1. Follow [Can your hosts use the keys?](../install/ceph.md#keys) to use `aes`.
2. Keys that were made before stay as they are. For a VM that still waits, delete its user. The plugin's message has the name:

    ```sh
    ceph auth rm client.ecto-<attachment>.<number>
    ```

    Do this only for a VM that does **not** run. The provider then makes a new user of the right type.

If the provider's log has `creating key with insecure key type ("aes") not allowed` or `cannot be used for auth`, the monitors do not allow
`aes` yet.

### The plugin lost its state { #lost-state }

The directory `/var/lib/ectobase/ceph-volumeplugin` was deleted, or is not the one that it was, while the host ran. The plugin
does not know any more which disks were here. So it connects none, and cannot say how the ones that were here ended. Each of these needs a Fence.

1. Look for the old directory. Often a mount is missing. If you have it back, restart the plugin.
2. Otherwise drain the host if you can, and restart it. After that the plugin works again.

**Do not put back an old copy**: the plugin would take it for complete. **Do not delete the file
`/run/ectobase/ceph-volumeplugin.boot` as well.** The host would then look freshly started, and disks that are in use would count as never
connected.

ectobase's part of it is [A plugin that lost its state](https://ectobase.dev/operate/volumes/#a-plugin-that-lost-its-state).

## A disk that the host cannot let go of { #stuck-device }

The VM is over or moves, and its old host does not release the disk. The plugin tries again until it can, and never uses force.

| Log of the volumeplugin | Cause | What to do |
|---|---|---|
| the device is open | the VM's process still runs, or a program on the host has it open | find it with `lsof /dev/mapper/ectobase-*` on the host |
| the same, and it names `/dev/rbd<number>` | a program on the host has that open | find it with `lsof /dev/rbd<number>*` |
| it names a device `which is open` | the host started a volume group that a guest has on its disk, and uses it. The log says where it is mounted, if the plugin can see that | unmount it, or end what uses it. The plugin removes the device then |
| it names a device `which is also on` another | the volume is on this disk and on another one. That may be a disk of the host, so the plugin leaves it alone | look at it with `lsblk -s /dev/<device>`. If nobody needs it, stop it with `vgchange -an <group>` or `dmsetup remove <name>` |
| it names a device `which is of type` cache, raid, thin-pool or another | the host started such a volume of a guest. To remove it, or to look at it with `dmsetup status`, may write to the disk, over what the guest wrote | the safest is a [Fence](../how-it-works/fencing.md), which ectobase orders by itself after a time (below): it cuts the host off first. Then restart the host |
| it names a device `which is not of device-mapper` | the host started a RAID that a guest has on its disk | stop it with `mdadm --stop /dev/<device>` |
| `Ceph does not answer within 10s`, for all disks | the host does not reach Ceph | repair the network. It goes on by itself, some seconds to about a minute later |
| the same, but only for this disk | the disk was cut off, and its user is gone, so the host cannot learn that | restart the host |
| a read fails | an object of the disk is damaged, or its address changed | look at the health of Ceph. What was not written yet can still arrive after that |
| `cannot tell whether a client of an ended attachment is left` | `/sys/kernel/debug` is not mounted | mount it. If the disk still does not come free, it needs a Fence |

Once nothing holds the disk, it comes free by itself. The plugin's udev rule should keep the host from starting what is on it:
[see what it covers](../install/hosts.md#udev), and whether the plugin's log says that it installed it.

**A restart of a host with such a device** may hang at the shutdown. Then reset it. No data is in danger: the old client is cut off, and
the disk may be in use elsewhere. If you want the block to end sooner afterwards, [end it on
evidence](blocks.md#release) with `rebooted`.

If nothing helps, the disk is freed by a Fence. ectobase orders one after a time that you can set:
[A host that never lets go although it is healthy](https://ectobase.dev/operate/volumes/#a-host-that-never-lets-go-although-it-is-healthy).

## I/O errors in a guest { #io-errors }

First see whether Ceph is healthy and the pool is not full. A quota that is reached stops the writes of all its disks.

If only one disk has errors, look at the log of its host. `-108` for its `rbd` device means that Ceph cut this client off:

- **Its VM was moved or recovered**: this is as it should be. The VM runs elsewhere.
- **Nobody fenced it**: it is the next case.

### Another disk had the same address { #same-address }

This can only happen with IPv4 monitors ([why](../how-it-works/fencing.md#same-address)). Compare two things:

```sh
cat /sys/bus/rbd/devices/<number>/client_addr   # on the host of the VM
```

and the `entry` of the lines `blocked an address` in the log of the provider. If they have the same address, a Fence of another disk hit
this one.

**Restart the VM.** Its disk gets another address. If the host does not let go of it,
[order the recovery](https://ectobase.dev/operate/machines/#order-the-recovery-of-an-epoch). Do not release the
block: it is there for the other disk.

## Fences { #fence-fails }

| You see | Cause | What to do |
|---|---|---|
| a Fence is not in effect | Ceph's monitors do not answer, or do not take the entry | look at the monitors. If one died, a Fence waits up to a minute for the others. ectobase repeats it |
| it fails with `cannot keep the fence` | the block could not be written down or was not found afterwards | the log says why. [If the record is lost](incidents.md#lost-record) |
| a Fence stays for more than a day | something holds the block | [A block that does not end](blocks.md#held) |
| a Fence has `Stands` | only an operator can end it | the message has the command. Read [End a block by hand](blocks.md) first |

### A cell that reached its limit { #limit }

Hosts of the cell say `FenceObligationLimit`, and new VMs there do not get their disks. 1,000 Fences of the cell
(`fence-obligation-limit`) are under way and cannot finish. Blocks that are in effect do not count.

The cause is always that Ceph's monitors do not take the entries. Find out why. As soon as they do, the next check finishes all of them,
within a minute. VMs that run go on, Fences are never refused, and other cells are not affected.

## Still stuck?

Write an [issue](https://github.com/ectobase/ectobase-provider-ceph/issues) with the versions, the logs and the message of the Volume or
Machine. Take out names and addresses that nobody else shall see. For a security problem use the
[private way](https://github.com/ectobase/ectobase-provider-ceph/security/policy) instead.
