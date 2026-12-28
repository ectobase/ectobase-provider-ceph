# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The Go tests that need krbd and root (make test-vm), run as root on
# hostA against the cluster of the machine ceph. make test-vm builds the test binaries into
# $ECTOBASE_VMTEST_BIN and passes the dev shell's PATH as
# $ECTOBASE_VMTEST_PATH (the registry and qemu-img of the end-to-end tests).
import os

ceph_ready([hostA])
bindir = os.environ["ECTOBASE_VMTEST_BIN"]
path = os.environ.get("ECTOBASE_VMTEST_PATH", "")
run = os.environ.get("ECTOBASE_VMTEST_RUN", "")
env = ("ECTOBASE_KRBD_TEST=1 ECTOBASE_CEPH_TEST_CONF=/etc/ceph/ceph.conf "
       f"ECTOBASE_HANDOVER_TIMES={os.environ.get('ECTOBASE_VMTEST_HANDOVER_TIMES', '')} "
       f"ECTOBASE_CEPH_TEST_KEYRING=/etc/ceph/ceph.client.admin.keyring PATH={path}:$PATH")
failed = []
for test in sorted(os.listdir(bindir)):
    if not test.endswith(".test"):
        continue
    hostA.copy_from_host(f"{bindir}/{test}", f"/root/{test}")
    # <test>.run, next to a binary, limits it to the tests it names.
    only = open(f"{bindir}/{test}.run").read().strip() if os.path.exists(f"{bindir}/{test}.run") else run
    # <test>.skip, next to a binary, skips the tests it names.
    skip = open(f"{bindir}/{test}.skip").read().strip() if os.path.exists(f"{bindir}/{test}.skip") else ""
    args = "-test.v -test.count=1 -test.timeout=20m" + (f" -test.run '{only}'" if only else "") + (f" -test.skip '{skip}'" if skip else "")
    # Into a file: a test with a request that waits in the kernel has said its last
    # word, but does not end.
    hostA.succeed(f"cd /tmp && {{ setsid sh -c \"{env} /root/{test} {args}; echo \\$? > /tmp/{test}.rc\" < /dev/null > /tmp/{test}.out 2>&1 & }}")
    hostA.execute(f"timeout 1300 sh -c 'until [ -s /tmp/{test}.rc ] || grep -qE \"^(PASS|FAIL|panic: .*)$\" /tmp/{test}.out; do sleep 0.5; done; sleep 5'", timeout=1400)
    status = hostA.execute(f"cat /tmp/{test}.rc 2>/dev/null")[1].strip() or "never"
    hostA.log(f"=== {test} (exit {status}) ===\n" + hostA.succeed(f"cat /tmp/{test}.out"))
    if status != "0":
        failed.append(test)
assert not failed, f"failed: {failed}"

# The udev rule that the plugin installed is gone after a real reboot, and the next start of the plugin
# brings it back before the first disk. A container does not reboot its udev.
rule = "/run/udev/rules.d/59-ectobase-disks.rules"
if not run and hostA.execute("systemd-detect-virt --container")[0] != 0:
    hostA.succeed(f"test -e {rule}")
    hostA.shutdown()
    hostA.start()
    hostA.wait_for_unit("multi-user.target")
    hostA.succeed(f"test ! -e {rule} && ceph -s > /dev/null")
    hostA.log(hostA.succeed(f"cd /tmp && {env} timeout 300 /root/krbdplugin.test -test.v -test.run '^TestKrbdTheHostKeepsOffTheGuestsDisks$' 2>&1"))
    hostA.succeed(f"test -e {rule}")
