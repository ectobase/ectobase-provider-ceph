# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# What block-ends.py and fence-forced.py share (flake.nix puts it before them): kernel
# clients on hostA that never stop writing, and the provider's own steps (TestBlockStep).
#
# As containers hostA and hostB have one kernel. Each mapping has a client of its own all the
# same (noshare), with its own user, address and connections, also of one image on both hosts.
# So a mapping is looked up by its user, never by its image.
import os
import re
import time

ceph_ready([hostA, hostB])
adm = hostB
TTL = 60
NEXT, LATE = "021", "146"  # 0x11 and 0x66, as od prints them
CEPH_PORTS = "{ 3300, 6800-7568 }"
MONS = ",".join(re.findall(r"v2:([\d.]+:\d+)", adm.succeed("cat /etc/ceph/ceph.conf")))
FROM = hostA.succeed("ip -o -4 addr show dev eth1 scope global").split()[3].split("/")[0]
BIN, PATH = os.environ["ECTOBASE_VMTEST_BIN"], os.environ.get("ECTOBASE_VMTEST_PATH", "")
adm.copy_from_host(f"{BIN}/rbdruntime.test", "/root/rbdruntime.test")
adm.succeed("head -c 4096 /dev/zero | tr '\\0' '\\021' > /tmp/next")
hostA.succeed("head -c 4096 /dev/zero | tr '\\0' '\\146' > /tmp/late")
begun = time.time()


def fact(what, out=""):
    hostA.log(f"FACT {time.time() - begun:.0f} s: {what}: " + " | ".join(l.strip() for l in str(out).strip().splitlines()))


def until(f, what, limit):
    end = time.time() + limit
    while not f():
        assert time.time() < end, f"never: {what}"
        time.sleep(1)


def step(name, **kw):
    """One step with the provider's code. It returns what the step says."""
    env = " ".join(f"{k}={shlex.quote(v)}" for k, v in {"STEP": name, **kw}.items())
    st, out = adm.execute(
        "cd /tmp && ECTOBASE_CEPH_TEST_CONF=/etc/ceph/ceph.conf ECTOBASE_CEPH_TEST_KEYRING=/etc/ceph/ceph.client.admin.keyring "
        f"PATH={PATH}:$PATH {env} /root/rbdruntime.test -test.run '^TestBlockStep$' -test.timeout 5m 2>&1", timeout=330)
    said = [l[5:] for l in out.splitlines() if l.startswith("SAID ")]
    assert st == 0 and len(said) == 1, f"{name} {kw}: {out[-5000:]}"
    return json.loads(said[0])


def secrets():
    """The numbers of the secrets that seal the tickets for the OSDs."""
    data = json.loads(adm.succeed("ceph auth dump-keys -f json 2>/dev/null"))["data"]
    return [k["id"] for r in data["rotating_secrets"] if r["entity"]["type_str"] == "osd" for k in r["secrets"]["keys"]]


def objects(vol):
    return [f"rbd_data.{vol['id']}.{i:016x}" for i in range(16)]


def data(vol):
    """The first byte of each object, as the OSDs have it."""
    return [adm.succeed(f"timeout 60 rados -p rbd -N {vol['ns']} get {o} /tmp/o && od -An -to1 -N1 /tmp/o").strip() for o in objects(vol)]


def mapped(host, vol, options=""):
    """The device of vol on host, mapped with the user and the address of vol."""
    user, key = vol["user"], adm.succeed(f"ceph auth print-key client.{vol['user']}").strip()
    vol["key"] = key
    add = f"{MONS} name={user},key=client.{user},noshare,ms_mode=prefer-crc,osd_idle_ttl=3600,_pool_ns={vol['ns']},ip={vol['ip']}{options} rbd {vol['image']} -"
    host.succeed(f"keyctl session m sh -c 'printf %s {key} | base64 -d | keyctl padd ceph client.{user} @s && echo \"{add}\" > /sys/bus/rbd/add_single_major'")
    vol["dev"] = dev = "/dev/rbd" + host.succeed(f"grep -l 'name={user},' /sys/bus/rbd/devices/*/config_info").strip().split("/")[5]
    host.wait_until_succeeds(f"test -b {dev}", timeout=10)
    return dev


def zombie():
    """A new volume that hostA has mapped, and never stops writing to."""
    vol = step("volume", HOST=FROM)
    vol["id"] = json.loads(adm.succeed(f"rbd info --format json rbd/{vol['ns']}/{vol['image']}"))["id"]
    user, dev = vol["user"], mapped(hostA, vol)
    vol["stop"], vol["tries"] = f"/tmp/stop-{user}", f"/tmp/tries-{user}"
    # One write to each object that has to succeed: before it there is no object to look at.
    hostA.succeed(f"for i in $(seq 0 15); do timeout 20 dd if=/tmp/late of={dev} bs=4096 count=1 seek=$((i * 1024)) oflag=direct 2>/dev/null || exit 1; done; : > {vol['tries']}")
    assert set(data(vol)) == {LATE}, "the client's writes succeeded, but are not there"
    # The driver's shell ends at the first command that fails, and a refused write is one.
    hostA.succeed(f"for i in $(seq 0 15); do (set +e; while [ ! -e {vol['stop']} ]; do timeout 20 dd if=/tmp/late of={dev} bs=4096 count=1 seek=$((i * 1024)) oflag=direct 2>/dev/null; echo $? >> {vol['tries']}; sleep 0.5; done </dev/null >/dev/null 2>&1 &); done")
    until(lambda: tries(vol)["succeeded"] >= 16, "the client goes on writing", 30)
    assert tries(vol)["failed"] == 0, tries(vol)
    at = {json.loads(adm.succeed(f"ceph osd map rbd {o} {vol['ns']} -f json 2>/dev/null"))["acting_primary"] for o in objects(vol)}
    assert at == {0, 1}, f"the volume is on the OSDs {at} only"
    return vol


def network(on):
    """hostA loses its network to Ceph, or has it back."""
    if on:
        hostA.succeed("nft delete table inet cut")
        return
    hostA.succeed("nft 'add table inet cut; add chain inet cut o { type filter hook output priority 0; }; add chain inet cut i { type filter hook input priority 0; }; "
                  f"add rule inet cut o tcp dport {CEPH_PORTS} drop; add rule inet cut i tcp sport {CEPH_PORTS} drop'")


def disconnected(vol):
    """hostA has lost its network: the OSDs lose its connections too, and none is left of vol."""
    ceph.succeed(f"ss -K dst {FROM} >/dev/null")
    until(lambda: not connected(vol), "no OSD has a connection of the client", 60)


def connected(vol):
    return any("client." + vol["user"] in users for users in step("connections").values())


def blocked(vol):
    return f"{vol['ip']}:0/0" in adm.succeed("ceph osd blocklist ls 2>/dev/null")


def fence(vol):
    """The Fence, the pass that notes the secret, and the next holder's data."""
    step("fence", VOL=vol["ns"])
    assert blocked(vol), "the Fence left no block"
    ends = step("pass")["ends"].get(vol["ns"], "")
    needs = re.match(r"by itself: secrets from \d+, needs (\d+)", ends)
    assert needs and blocked(vol), f"the block ends {ends or 'at once'}"
    vol["needs"] = int(needs[1])
    for o in objects(vol):
        adm.succeed(f"rados -p rbd -N {vol['ns']} put {o} /tmp/next --offset 0")
    assert set(data(vol)) == {NEXT}, "the next holder's data are not there"
    fact(f"fenced {vol['ns']}", f"{ends}; the monitors have {secrets()}")


def late(vol, seconds, when):
    """How many objects have a late write within seconds. All others are the next holder's."""
    hostA.succeed(f"echo -n > {vol['tries']}")
    end = time.time() + seconds
    while (found := data(vol)) and LATE not in found and time.time() < end:
        time.sleep(2)
    assert set(found) <= {NEXT, LATE}, found
    n = found.count(LATE)
    fact(f"late writes of {vol['ns']}, {when}", f"{n} of 16; {tries(vol)}")
    return n


def tries(vol):
    """The client's writes that ended since late() began: how many succeeded, and failed."""
    codes = hostA.succeed(f"cat {vol['tries']}").split()
    return {"succeeded": codes.count("0"), "failed": len(codes) - codes.count("0")}


def refused(vol, seconds, when):
    """The client's writes fail, and none is there."""
    assert late(vol, seconds, when) == 0
    t = tries(vol)
    assert t["failed"] > 0 and t["succeeded"] == 0, f"{when}: {t}"


def let_go(vols, others=()):
    """After the last check: the clients of vols on hostA end, and those of others on hostB.
    A client whose user is gone waits for Ceph for ever, and the kernel of containers outlives the
    test. So each gets its user back, and is blocked: its kernel hears that its writes are refused."""
    for vol in vols:
        adm.succeed(f"ceph osd blocklist add {vol['ip']}:0/0 2>/dev/null")
        put(adm, "/tmp/user", f"[client.{vol['user']}]\n\tkey = {vol['key']}\n\tcaps mon = \"allow r\"\n\tcaps osd = \"allow r\"\n")
        adm.succeed("ceph auth import -i /tmp/user 2>/dev/null")
        hostA.succeed(f"touch {vol['stop']}")
    for host, vol in [(hostA, v) for v in vols] + [(hostB, v) for v in others]:
        number = vol["dev"].removeprefix("/dev/rbd")
        until(lambda: host.execute(f"sh -c 'echo {number} > /sys/bus/rbd/remove_single_major' 2>/dev/null")[0] == 0, f"{vol['user']} lets go of its disk", 180)
