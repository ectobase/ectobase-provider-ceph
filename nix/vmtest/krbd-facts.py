# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# krbd facts the krbdplugin relies on (spec §11; the krbd plan's Decisions; make test-vm-facts),
# each logged with a "FACT" prefix. A record, not a test: it fails only when
# a step it needs fails.
hosts = [hostA, hostB]
ceph_ready(hosts)
admin = hostB
mon = ceph.succeed("grep mon_host /var/lib/ceph-test/ceph.conf").split("=")[1].strip()
admin.succeed("rbd namespace create rbd/vol1 && rbd create --size 64M rbd/vol1/disk")
admin.succeed("rbd create --size 64M --image-feature layering,exclusive-lock,journaling rbd/vol1/journaled")
keys = {}
for name, ro in [("ecto-a", False), ("ecto-b", False), ("ecto-ro", True)]:
    keys[name] = new_user(admin, name, "rbd", "vol1", "disk", ro)
for h in hosts:
    for n, k in keys.items():
        put(h, f"/etc/ceph/ceph.client.{n}.keyring", f"[client.{n}]\n\tkey = {k}\n", "0600")


def fact(what, out):
    hostA.log(f"FACT {what}: " + " | ".join(l.strip() for l in out.strip().splitlines()))


# 1. What `rbd device map` writes to sysfs and the keyring.
out = hostA.succeed("strace -f -e trace=add_key,openat,write -s 400 rbd device map -o noshare,ms_mode=crc --id ecto-a --keyring /etc/ceph/ceph.client.ecto-a.keyring rbd/vol1/disk 2>&1 | grep -E 'add_key|rbd/add|write\\(3, \"[0-9]' ")
fact("rbd device map syscalls", out)
fact("config_info", hostA.succeed("cat /sys/bus/rbd/devices/0/config_info"))
for f in ["pool", "pool_ns", "name", "image_id", "current_snap", "client_id", "client_addr", "major", "minor", "features"]:
    fact(f"sysfs {f}", hostA.succeed(f"cat /sys/bus/rbd/devices/0/{f}"))
hostA.succeed("rbd device unmap /dev/rbd0")

# 2. Our own add: the key in a session keyring, not on the command line;
# unlinked at once; the mapping keeps working.
key = keys["ecto-a"]
add = f"{mon.strip('[]').replace('v2:', '')} name=ecto-a,key=client.ecto-a,noshare,ms_mode=crc,_pool_ns=vol1 rbd disk -"
fact("our add string", add)
out = hostA.succeed(
    "keyctl session ecto-map sh -c '"
    f"id=$(printf %s {key} | base64 -d | keyctl padd ceph client.ecto-a @s) && echo key=$id && "
    f"echo \"{add}\" > /sys/bus/rbd/add_single_major && echo mapped && keyctl unlink $id @s && keyctl show @s' >/tmp/keyctl.out 2>&1; cat /tmp/keyctl.out")
fact("map through the keyring", out)
hostA.succeed("ls /sys/bus/rbd/devices/0")
fact("config_info (ours)", hostA.succeed("cat /sys/bus/rbd/devices/0/config_info"))
hostA.succeed("echo hello-krbd | dd of=/dev/rbd0 bs=512 count=1 conv=sync oflag=direct status=none")
fact("I/O after the key was unlinked and its session ended", hostA.succeed("dd if=/dev/rbd0 bs=512 count=1 iflag=direct status=none | head -c 10"))
# Without the key in the caller's keyrings the add fails.
st, out = hostA.execute(f"sh -c 'echo \"{add}\" > /sys/bus/rbd/add_single_major' 2>&1")
fact("add without the key", f"exit {st}: {out} / dmesg: " + hostA.succeed("dmesg | tail -3"))

# 3. noshare: the same user mapped twice gets two clients; without it, one.
hostA.succeed("rbd device map -o noshare,ms_mode=crc --id ecto-a --keyring /etc/ceph/ceph.client.ecto-a.keyring rbd/vol1/disk")
fact("noshare client ids", hostA.succeed("cat /sys/bus/rbd/devices/0/client_id /sys/bus/rbd/devices/1/client_id | tr '\\n' ' '"))
hostA.succeed("rbd device unmap /dev/rbd1")
hostA.succeed("rbd device map -o ms_mode=crc --id ecto-a --keyring /etc/ceph/ceph.client.ecto-a.keyring rbd/vol1/disk")
hostA.succeed("rbd device map -o ms_mode=crc --id ecto-a --keyring /etc/ceph/ceph.client.ecto-a.keyring rbd/vol1/disk")
fact("shared client ids (no noshare)", hostA.succeed("cat /sys/bus/rbd/devices/1/client_id /sys/bus/rbd/devices/2/client_id | tr '\\n' ' '"))
hostA.succeed("rbd device unmap /dev/rbd2 && rbd device unmap /dev/rbd1")

# 4. EBUSY while open; NotFound for an unknown id; force.
hostA.succeed("systemd-run --unit=holder -p Environment=PATH=/run/current-system/sw/bin sh -c 'exec 3</dev/rbd0; sleep 1000'")
hostA.sleep(1)
st, out = hostA.execute("sh -c 'echo 0 > /sys/bus/rbd/remove_single_major' 2>&1")
fact("remove while open", f"exit {st}: {out}")
hostA.succeed("systemctl stop holder")
st, out = hostA.execute("sh -c 'echo 0 > /sys/bus/rbd/remove_single_major' 2>&1")
fact("remove when closed", f"exit {st}: {out}")
st, out = hostA.execute("sh -c 'echo 99 > /sys/bus/rbd/remove_single_major' 2>&1")
fact("remove of an unknown id", f"exit {st}: {out}")

# 5. Read-only: ro caps with and without the ro option.
out = hostA.succeed("rbd device map -o noshare,ms_mode=crc,ro --id ecto-ro --keyring /etc/ceph/ceph.client.ecto-ro.keyring rbd/vol1/disk")
dev = out.strip()
fact("ro map", dev + " getro=" + hostA.succeed(f"blockdev --getro {dev}"))
st, out = hostA.execute(f"echo x | dd of={dev} bs=512 count=1 conv=sync oflag=direct 2>&1")
fact("write to a ro mapping", f"exit {st}: {out}")
fact("read from a ro mapping", hostA.succeed(f"dd if={dev} bs=512 count=1 iflag=direct status=none | head -c 10"))
hostA.succeed(f"rbd device unmap {dev}")
st, out = hostA.execute("rbd device map -o noshare,ms_mode=crc --id ecto-ro --keyring /etc/ceph/ceph.client.ecto-ro.keyring rbd/vol1/disk 2>&1")
fact("rw map with ro caps", f"exit {st}: {out} / dmesg: " + hostA.succeed("dmesg | tail -3"))
if st == 0:
    dev = out.strip().splitlines()[-1]
    st2, out2 = hostA.execute(f"timeout 30 sh -c 'echo x | dd of={dev} bs=512 count=1 conv=sync oflag=direct' 2>&1")
    fact("write with ro caps", f"exit {st2}: {out2} / dmesg: " + hostA.succeed("dmesg | tail -4"))
    hostA.execute(f"rbd device unmap -o force {dev}")

# 6. An image with a feature the kernel lacks.
st, out = hostA.execute("rbd device map -o noshare,ms_mode=crc rbd/vol1/journaled 2>&1")
fact("map of a journaling image (admin)", f"exit {st}: {out}")
st, out = hostA.execute(f"echo \"{mon.strip('[]').replace('v2:', '')} name=admin,secret=$(ceph auth print-key client.admin),noshare,ms_mode=crc,_pool_ns=vol1 rbd journaled -\" > /sys/bus/rbd/add_single_major 2>&1")
fact("sysfs add of a journaling image", f"exit {st}: {out} / dmesg: " + hostA.succeed("dmesg | tail -2"))

# 7. Device node ownership, as krbdplugin does it: a raw sysfs add (the key
# through a keyring), chown and chmod at once, udev settle, then an
# O_DIRECT write and close (udev watches block devices: a close after a
# write is a change event that reapplies its rules).
out = hostA.succeed(
    "keyctl session ecto-own sh -c '"
    f"id=$(printf %s {key} | base64 -d | keyctl padd ceph client.ecto-a @s) && "
    f"echo \"{add}\" > /sys/bus/rbd/add_single_major && keyctl unlink $id @s >/dev/null' && "
    "dev=/dev/rbd$(grep -l 'name=ecto-a,' /sys/bus/rbd/devices/*/config_info | head -1 | cut -d/ -f6) && "
    "chown root:kvm $dev && chmod 0660 $dev && echo after-chown $(stat -c '%G %a' $dev) && "
    "udevadm settle && echo after-settle $(stat -c '%G %a' $dev) && "
    "echo own | dd of=$dev bs=512 count=1 conv=sync oflag=direct status=none && udevadm settle && sleep 2 && "
    "echo after-write-and-close $(stat -c '%G %a' $dev) && echo $dev")
fact("device node after a raw add, chown, settle, an O_DIRECT write and close", out)
dev = out.strip().splitlines()[-1]
fact("udev attribute walk of the device (config_info)", hostA.succeed(f"udevadm info --attribute-walk {dev} | grep -E 'looking at|config_info'"))
# The deploy docs' udev rule, belt and braces: from /run/udev/rules.d, on a
# new mapping.
hostA.succeed("mkdir -p /run/udev/rules.d && printf '%s\\n' "
              "'ACTION==\"add|change\", SUBSYSTEM==\"block\", KERNEL==\"rbd[0-9]*\", ENV{DEVTYPE}==\"disk\", ATTRS{config_info}==\"* name=ecto-*\", GROUP=\"kvm\", MODE=\"0660\"' "
              "> /run/udev/rules.d/60-ectobase-rbd.rules && udevadm control --reload")
devR = hostA.succeed("rbd device map -o noshare,ms_mode=crc --id ecto-b --keyring /etc/ceph/ceph.client.ecto-b.keyring rbd/vol1/disk").strip()
hostA.succeed("udevadm settle")
fact("a new ecto- mapping with the udev rule", hostA.succeed(f"stat -c '%n %U %G %a' {devR}"))
hostA.succeed(f"rbd device unmap {devR} && rm /run/udev/rules.d/60-ectobase-rbd.rules && udevadm control --reload")

# 8. Lock handover between two live clients (dual hold), mon 'allow r'.
devB = hostB.succeed("rbd device map -o noshare,ms_mode=crc --id ecto-b --keyring /etc/ceph/ceph.client.ecto-b.keyring rbd/vol1/disk").strip()
hostA.succeed(f"echo A1 | dd of={dev} bs=512 count=1 conv=sync oflag=direct status=none")
fact("lock after A writes", admin.succeed("rbd lock ls rbd/vol1/disk"))
t = hostB.succeed(f"s=$(date +%s%N); echo B1 | dd of={devB} bs=512 seek=1 count=1 conv=sync oflag=direct status=none; echo $(( ($(date +%s%N)-s)/1000000 ))ms")
fact("B's first write (handover)", t + " lock: " + admin.succeed("rbd lock ls rbd/vol1/disk"))
t = hostA.succeed(f"s=$(date +%s%N); echo A2 | dd of={dev} bs=512 seek=2 count=1 conv=sync oflag=direct status=none; echo $(( ($(date +%s%N)-s)/1000000 ))ms")
fact("A's write back (handover)", t)

# 9. A dead owner: A holds the lock and vanishes from the network.
addrA = hostA.succeed(f"cat /sys/bus/rbd/devices/{dev.replace('/dev/rbd', '')}/client_addr").strip()
fact("A's client_addr", addrA)
hostA.block()
hostA.sleep(40)  # past osd_client_watch_timeout (30 s)
hostB.succeed(f"systemd-run --unit=bwrite -p Environment=PATH=/run/current-system/sw/bin sh -c 's=$(date +%s); echo B2 | dd of={devB} bs=512 seek=3 count=1 conv=sync oflag=direct; echo rc=$? after $(( $(date +%s)-s ))s > /tmp/bwrite'")
hostB.sleep(30)
fact("B's write to a dead owner's image after 30 s", hostB.execute("cat /tmp/bwrite 2>&1")[1] + " / dmesg: " + hostB.succeed("dmesg | grep -i 'rbd\\|libceph' | tail -6"))
fact("lock with the dead owner", admin.succeed("rbd lock ls rbd/vol1/disk"))
# The provider's Fence: blocklist the owner, break its lock.
admin.succeed(f"ceph osd blocklist add {addrA}")
lock = json.loads(admin.succeed("rbd lock ls --format json rbd/vol1/disk"))
for l in lock:
    admin.succeed(f"rbd lock rm rbd/vol1/disk {shlex.quote(l['id'])} {l['locker']}")
t = hostB.succeed(f"s=$(date +%s%N); timeout 120 sh -c 'echo B3 | dd of={devB} bs=512 seek=3 count=1 conv=sync oflag=direct status=none'; echo rc=$? $(( ($(date +%s%N)-s)/1000000 ))ms")
fact("B's write after the Fence", t + " lock: " + admin.succeed("rbd lock ls rbd/vol1/disk") + " / dmesg: " + hostB.succeed("dmesg | grep -i 'rbd\\|libceph' | tail -4"))

# 10. The blocklisted client comes back.
hostA.unblock()
st, out = hostA.execute(f"timeout 60 sh -c 'echo A3 | dd of={dev} bs=512 seek=4 count=1 conv=sync oflag=direct' 2>&1")
fact("A's write after it was blocklisted", f"exit {st}: {out} / dmesg: " + hostA.succeed("dmesg | grep -i 'rbd\\|libceph' | tail -5"))
st, out = hostA.execute(f"timeout 60 dd if={dev} bs=512 count=1 iflag=direct status=none 2>&1 | head -c 40")
fact("A's read after it was blocklisted", f"exit {st}: {out}")
st, out = hostA.execute(f"sh -c 'echo {dev.replace('/dev/rbd', '')} > /sys/bus/rbd/remove_single_major' 2>&1")
fact("unmap of a blocklisted mapping", f"exit {st}: {out}")
fact("data on the image", hostB.succeed(f"for i in 0 1 2 3 4; do dd if={devB} bs=512 skip=$i count=1 iflag=direct status=none | head -c 3; echo; done | tr '\\n' ' '"))

# 11. krbdplugin's own options: config_info echoes the add string (ro and
# mount_timeout included); mount_timeout bounds an add whose monitors do
# not answer (the default is 60 s). The driver runs commands under set -e:
# a failing step is caught with ||.
roadd = f"{mon.strip('[]').replace('v2:', '')} name=ecto-ro,key=ectobase:ecto-ro:1,noshare,ms_mode=prefer-crc,mount_timeout=5,_pool_ns=vol1,ro rbd disk -"
out = hostA.succeed(
    "keyctl session ecto-ro sh -c '"
    f"id=$(printf %s {keys['ecto-ro']} | base64 -d | keyctl padd ceph ectobase:ecto-ro:1 @s) && "
    f"echo \"{roadd}\" > /sys/bus/rbd/add_single_major && keyctl invalidate $id' && "
    "d=$(grep -l 'name=ecto-ro,' /sys/bus/rbd/devices/*/config_info | head -1 | cut -d/ -f6) && "
    "cat /sys/bus/rbd/devices/$d/config_info && echo getro=$(blockdev --getro /dev/rbd$d) && udevadm settle && echo $d > /sys/bus/rbd/remove_single_major")
fact("config_info of krbdplugin's read-only add", out)
st, out = hostA.execute("k=$(ceph auth print-key client.admin) && t0=$(date +%s%N) && rc=0 && { echo \"192.0.2.1:3300 name=admin,secret=$k,noshare,ms_mode=prefer-crc,mount_timeout=3 rbd disk -\" > /sys/bus/rbd/add_single_major; } 2>&1 || rc=$?; echo \"rc=$rc the add took $(( ($(date +%s%N)-t0)/1000000 ))ms\"")
fact("add with mount_timeout=3 and no monitor answering", out + " / dmesg: " + hostA.succeed("dmesg | grep -i 'libceph\\|rbd' | tail -2"))

hostA.log("FACTS DONE")
