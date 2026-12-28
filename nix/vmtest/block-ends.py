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
let_go([early, vol, blind])
