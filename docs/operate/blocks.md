---
title: "End a block by hand"
description: "What holds a block, how to end it on evidence, and what it means to force it"
---

# End a block by hand

A block keeps a host that was lost from writing to a disk. It [ends by itself](../how-it-works/fencing.md#end-of-a-block)
after about 3 to 4 hours, so you need this page only if it does not, or if you cannot wait.

The commands use [`cephctl`](index.md#commands).

## A block that does not end { #held }

```sh
cephctl fence list
```

`ENDS` says what each one waits for. `by itself: secrets from 17, needs 19` is normal: Ceph has to change its secrets twice.
If a block is held, the metric `ectobase_ceph_fence_removal_held` has the `reason`, and the provider's log names the OSD or
the client (`blocks cannot end by themselves`):

| `reason` | What it is | What ends it |
|---|---|---|
| `osd` | an OSD does not answer, or cannot reach a monitor. **One OSD that is down holds all blocks of the cluster** | bring the OSD back. If it is gone for good: `ceph osd purge` |
| `connection` | an OSD still has a connection of the old client | its host lets go of the disk, restarts or is turned off. After that it takes up to 15 minutes |
| `option` | `osd_discard_disconnected_ops` is off at an OSD | turn it on, as is the default |
| `ceph` | Ceph is older than 20.2.4, or the check failed | update Ceph. Else see the log |
| `user` | the Fence is not in effect yet | nothing. ectobase repeats it |
| `operator` | the block came from a [lost fence record](incidents.md#lost-record), or is a range | [end it on evidence](#release) |

## End it on evidence { #release }

You need to **know** that the old client cannot write any more. This counts:

| `--evidence` | You have checked that |
|---|---|
| `unmapped` | the device of this disk is gone on the old host, and nothing of it is under way. Not possible for blocks from a lost record |
| `rebooted` | the old host was restarted, **and** no OSD has a connection of the client |
| `physically-fenced` | the old host was cut from power or network and comes back under your control, **and** no OSD has a connection of the client |

This does **not** count: that the host is Ready again or its Lease ran out, that its Host object is deleted, that the Ceph user is deleted or
has no rights, that the host says it let go, or that some time has passed.

1. **Find the obligation**, and note its `ID`, the number after `as of`, and the address in `ENTRY`:

    ```sh
    cephctl fence list
    ```

2. **For `rebooted` and `physically-fenced`, ask the OSDs.** An OSD can hold a write that the host sent before it went
   down. No OSD may list a connection from the address:

    ```sh
    for osd in $(ceph osd ls); do
      echo "osd.$osd"
      ceph tell osd.$osd messenger dump client | grep -F '<address>'
    done
    ```

    An OSD closes the connection of a host that is gone after 15 minutes. If one that is up does not answer, or does not know
    the command, stop here and leave the block. `fence release` does not check this for you.

3. **Release it:**

    ```sh
    cephctl fence release --obligation=<ID> --as-of=<number> \
      --evidence=rebooted --note='<what was checked, and by whom>'
    ```

    The answer lists what was released and which entries were removed or kept. An entry stays while another obligation needs it. The command is
    refused if the entry was needed again since you listed it. Then list it again, and check that Fence too.

The last 100 releases stay in the record, with evidence and note.

## Force it { #force }

!!! danger "This can destroy the disk"

    If the old client still runs, it writes beside the VM that has the disk now. Neither of them notices. The file system is then
    damaged, and only a backup helps. The provider checks nothing: that is what the force is for.

This is for a disaster, when nobody can say any more what became of a host. Before you do it:

1. **Can you wait?** The VM does not wait for the end of a block. It runs as soon as the Fence is in effect.
2. **Can you turn the old host off?** Do it. Then you have evidence, `physically-fenced`, and need no force.
3. **Does an OSD have a connection from the address?** Use the loop above. If one has, the client lives: do not force.
4. **If you must go on**, stop the VM that has the disk first, and leave it stopped until the old host is off.

There are two ways:

- **Through ectobase**, for a whole Fence: [Forcing the end of a Fence](https://ectobase.dev/operate/fences/#forcing-the-end-of-a-fence).
  Its blocks go at once. If the Fence was not in effect yet, nobody gets blocked at all, and the old client writes on until its
  tickets run out or longer. That is the more dangerous case. Blocks of other Fences stay, and so do those from a lost fence
  record: the answer is then `Stands`, with a command for the second way.
- **By obligation**, with `fence release` as above and `--evidence=forced`. The checks of the command itself stay.

`fence list` shows below its table what was forced. Check the data of the disk afterwards.

## Without automatic ends { #switch }

To end blocks the provider makes a Ceph user for some seconds that may [give orders to the
OSDs](../reference/ceph.md#fence-ask), but not read or write data. If you do not want that, set `end-fence-blocks: false` for every pool
of the Ceph cluster. Then:

- each block, and with it each Fence, stays until an operator releases it. A namespace that has a Fence cannot be deleted before;
- `ectobase_ceph_fence_removal_held` has no values. Watch `ectobase_ceph_client_blocks` instead;
- `ENDS` in `fence list` still says `by itself`, as the command does not know the flag.

With a Ceph before 20.2.4 it is the same, whatever the flag says.

If the provider was killed in the middle of a pass just before you switched it off, its user is left.
[Remove it](index.md#remove) with `ceph auth rm`.
