# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# How a Fence ends while the old client lives and never stops writing (block-clients.py;
# make test-vm-fence-forced): by force, which lets the client write beside the next holder,
# and by itself, which does not. Tickets live a minute here (flake.nix).
#
# The next holder is a kernel client too, on hostB, with the image's lock. What it writes
# is there before each look for a late write, so a late one came after it. Lines with FACT
# are the evidence.
THERE = hostB.succeed("ip -o -4 addr show dev eth1 scope global").split()[3].split("/")[0]
LIFTED, ENDS = "FENCE_BLOCK_LIFTED", "FENCE_BLOCK_ENDS_BY_ITSELF"


def unfence(vol, **kw):
    """What the provider says is left of the Fence of vol."""
    said = step("unfence", VOL=vol["ns"], **kw)
    fact(f"Unfence of {vol['ns']} {kw or ''}", f"{said['block']} {said['message']}")
    return said["block"]


def has_user(vol):
    return f"client.{vol['user']}\n" in adm.succeed("ceph auth ls 2>/dev/null")


def listed(vol):
    """Any entry for the client's address counts: one that takes a lock over adds its own kind."""
    return f"{vol['ip']}:" in adm.succeed("ceph osd blocklist ls 2>/dev/null")


def next_holder(vol):
    """The next epoch's holder has mapped vol on hostB, with the lock, as the node plugin does."""
    vol["holder"] = step("next", VOL=vol["ns"], HOST=THERE)
    vol["next"] = mapped(hostB, vol["holder"], ",exclusive")


def next_writes(vol):
    hostB.succeed(f"for i in $(seq 0 15); do timeout 60 dd if=/tmp/next of={vol['next']} bs=4096 count=1 seek=$((i * 1024)) oflag=direct 2>/dev/null || exit 1; done")


def beside(vol, when):
    """The danger: the old client writes over what the next holder has just written."""
    next_writes(vol)
    assert late(vol, TTL, when) > 0, f"{when}: the old client writes nothing, so the danger is not the documented one"


fact("the secrets", secrets())
kept, after, before = zombie(), zombie(), zombie()
fence(kept)
fence(after)

# After the Fence: the block holds beside the next holder, until an operator ends it by force.
next_holder(after)
next_writes(after)
assert unfence(after) == ENDS
refused(after, 10, "with its block, beside the next holder")
assert unfence(after, FORCED="1") == LIFTED
assert not listed(after) and not has_user(after), "the forced end left the block or the user"
assert blocked(kept) and has_user(kept), "the forced end took another Fence's block or user"
beside(after, "after the forced end of its Fence")

# Before the Fence: nobody is blocked, not by the lock that the next holder takes either.
assert unfence(before) == "FENCE_BLOCK_STANDS", "a Fence that never came is in effect"
assert unfence(before, FORCED="1") == LIFTED
assert not has_user(before), "the forced end left the user"
next_holder(before)
beside(before, "after a forced end before its Fence")
step("fence", VOL=before["ns"])
assert not listed(before), "a block came after the forced end"
beside(before, "after its Fence came late")
assert unfence(before) == LIFTED

# The host loses its network. The clients that were forced have no user since, so their
# tickets become worthless. The block of kept ends by itself.
worthless = max(secrets()) + 2
network(False)
for vol in (kept, after, before):
    disconnected(vol)
end = time.time() + 15 * TTL
while True:
    p = step("pass")
    if not blocked(kept):
        break
    assert unfence(kept) == ENDS
    assert time.time() < end, f"the block does not end: {p}"
    time.sleep(5)
assert min(secrets()) >= kept["needs"], "the block ended before the tickets were worthless"
assert unfence(kept) == LIFTED
assert not has_user(kept), "the user outlives its block"
step("fence", VOL=kept["ns"])
assert not listed(kept), "a late Fence set the block again"
until(lambda: min(secrets()) >= worthless, "the tickets of the forced ones are worthless", 5 * TTL)

# With its network back, none of them writes any more. The next holders have just written to every
# object, so their clients are connected: what a kernel that both hosts share says from here on
# about a refused ticket is about hostA's.
for vol in (after, before):
    next_writes(vol)
hostA.succeed("dmesg -C")
network(True)
for vol, seconds in ((kept, 75), (after, 10), (before, 10)):
    assert late(vol, seconds, "with worthless tickets, and its network back") == 0
    assert tries(vol)["succeeded"] == 0, tries(vol)
    assert set(data(vol)) == {NEXT}
said = hostA.succeed("dmesg | grep libceph | tail -8 || true")
fact("the clients' kernel since", said)
assert "authorization to osd failed: -13" in said, "the clients did not even try: this shows nothing"
fact("all as it should be")
let_go([kept, after, before], [after["holder"], before["holder"]])
