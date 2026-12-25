# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# A client that was cut off writes nothing, neither while its block stands nor after
# the block has ended by itself (pkg/rbdruntime/blockend.go; make test-vm-block-ends).
#
# The Fence and the passes are the provider's own (TestBlockStep). The clients are the
# kernel's, on hostA. They go on writing 0x66 to the first block of every object, over
# and over, whatever comes back. The next holder's 0x11 is written past the image's
# lock, so that only Ceph can stop them. Tickets live a minute here (flake.nix). The
# clients keep their connections as long as they can (osd_idle_ttl): by itself the kernel
# ends one after a minute without a request, and then its block may end. Lines with FACT
# are the evidence.
#
# Two controls show that the test would see a late write: a pass is told that the
# tickets are over, or that a client has no connection, and then its writes do land.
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


def zombie():
    """A new volume that hostA has mapped, and never stops writing to."""
    vol = step("volume", HOST=FROM)
    vol["id"] = json.loads(adm.succeed(f"rbd info --format json rbd/{vol['ns']}/{vol['image']}"))["id"]
    user, key = vol["user"], adm.succeed(f"ceph auth print-key client.{vol['user']}").strip()
    add = f"{MONS} name={user},key=client.{user},noshare,ms_mode=prefer-crc,osd_idle_ttl=3600,_pool_ns={vol['ns']},ip={vol['ip']} rbd {vol['image']} -"
    hostA.succeed(f"keyctl session m sh -c 'printf %s {key} | base64 -d | keyctl padd ceph client.{user} @s && echo \"{add}\" > /sys/bus/rbd/add_single_major'")
    dev = "/dev/rbd" + hostA.succeed(f"grep -l 'name={user},' /sys/bus/rbd/devices/*/config_info").strip().split("/")[5]
    hostA.wait_until_succeeds(f"test -b {dev}", timeout=10)
    vol["stop"], vol["tries"] = f"/tmp/stop-{user}", f"/tmp/tries-{user}"
    # The driver's shell ends at the first command that fails, and a refused write is one.
    hostA.succeed(f"for i in $(seq 0 15); do (set +e; while [ ! -e {vol['stop']} ]; do timeout 20 dd if=/tmp/late of={dev} bs=4096 count=1 seek=$((i * 1024)) oflag=direct 2>/dev/null; echo $? >> {vol['tries']}; sleep 0.5; done </dev/null >/dev/null 2>&1 &); done")
    until(lambda: set(data(vol)) == {LATE}, "the client writes", 30)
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


fact("the secrets", secrets())

# Control: a pass that does not wait for the tickets to become worthless. The client
# lost its network, and no OSD has a connection of it.
early = zombie()
network(False)
fence(early)
disconnected(early)
assert min(secrets()) < early["needs"], "the tickets are worthless already: this shows nothing"
step("pass", LIE="secrets")
assert not blocked(early), "the control did not end the block"
network(True)
assert late(early, TTL, "CONTROL, its ticket was still good") > 0, "the control shows no late write: this test would not see one"
hostA.succeed(f"touch {early['stop']}")

# The block of vol ends as it should. That of blind ends by a pass that overlooks its
# connections. Both clients keep writing, with their network.
vol, blind = zombie(), zombie()
fence(vol)
fence(blind)
while True:
    p = step("pass")
    assert blocked(vol) and blocked(blind), "a block ended before its time"
    if min(secrets()) >= max(vol["needs"], blind["needs"]):
        break
    assert not p["held"]["connection"] or min(secrets()) >= min(vol["needs"], blind["needs"]), p
    time.sleep(5)
p = step("pass")
fact("the tickets are worthless, and the clients still connected", f"secrets {secrets()}; {p}")
assert p["held"]["connection"] == 2 and blocked(vol) and blocked(blind), p
refused(vol, 10, "with its block")
refused(blind, 10, "with its block")
step("pass", LIE="connections", BLIND="client." + blind["user"])
assert blocked(vol) and not blocked(blind), "the control ended the wrong block"
assert late(blind, TTL, "CONTROL, it was still connected") > 0, "the control shows no late write: this test would not see one"
refused(vol, 10, "with its block, beside the control")
hostA.succeed(f"touch {blind['stop']}")

# The host of vol loses its network, and the next pass ends the block.
network(False)
disconnected(vol)
p = step("pass")
assert not blocked(vol), f"the block does not end: {p}"
assert min(secrets()) >= vol["needs"], "the block ended before the tickets were worthless"
users = adm.succeed("ceph auth ls 2>/dev/null")
assert vol["user"] not in users and "fence-ask" not in users, "a user outlives its block, or its pass"
fact("the block has ended by itself", f"secrets {secrets()}, needed {vol['needs']}")
hostA.succeed("dmesg -C")
network(True)
assert late(vol, 75, "after its block, with its network back") == 0
assert tries(vol)["succeeded"] == 0, tries(vol)
assert set(data(vol)) == {NEXT}
said = hostA.succeed("dmesg | grep libceph | tail -8 || true")
fact("the client's kernel since", said)
assert "authorization to osd failed: -13" in said, "the client did not even try: this shows nothing"
fact("all as it should be")
