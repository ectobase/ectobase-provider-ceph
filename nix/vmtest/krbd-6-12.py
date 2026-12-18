# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# krbd on Linux 6.12, whose libceph cannot use aes256k keys (Ceph 20's
# default; the kernel has them from 7.0 and 6.18.66): mapping with one
# fails, and the volumeprovider's --attachment-key-type=aes makes mapping
# work, with the monitors allowing aes besides aes256k and still
# preferring aes256k (make test-vm-6.12). The Go tests are those of
# $ECTOBASE_VMTEST_BIN, as in gotests.py.
import os

ceph_ready([hostA])
kernel = hostA.succeed("uname -r").strip()
assert kernel.startswith("6.12."), f"the host runs {kernel}, not 6.12"

# The monitors allow aes keys too; the preferred cipher (new keys' type)
# and the service cipher (the tickets' secrets) stay aes256k.
hostA.succeed("ceph mon set auth_allowed_ciphers aes256k,aes")
monmap = json.loads(hostA.succeed("ceph mon dump -f json 2>/dev/null"))
ciphers = {k: monmap[k] for k in ["auth_allowed_ciphers", "auth_preferred_cipher", "auth_service_cipher"]}
hostA.log(f"monitors: {ciphers}")
assert monmap["auth_preferred_cipher"]["name"] == "aes256k", ciphers
assert monmap["auth_service_cipher"]["name"] == "aes256k", ciphers
# The monitors create aes keys from their next health check on
# (mon_auth_allow_insecure_key defaults to true once aes is allowed).
hostA.wait_until_succeeds("ceph auth get-or-create client.probe-aes --key_type aes >/dev/null && ceph auth rm client.probe-aes", timeout=60)

bindir = os.environ["ECTOBASE_VMTEST_BIN"]
path = os.environ.get("ECTOBASE_VMTEST_PATH", "")
env = ("ECTOBASE_KRBD_TEST=1 ECTOBASE_CEPH_TEST_CONF=/etc/ceph/ceph.conf "
       "ECTOBASE_CEPH_TEST_KEYRING=/etc/ceph/ceph.client.admin.keyring "
       "ECTOBASE_ATTACHMENT_KEY_TYPE=aes ECTOBASE_KRBD_NO_AES256K=1 "
       f"PATH={path}:$PATH")
failed = []
for test in sorted(os.listdir(bindir)):
    if not test.endswith(".test"):
        continue
    hostA.copy_from_host(f"{bindir}/{test}", f"/root/{test}")
    only = open(f"{bindir}/{test}.run").read().strip()
    status, out = hostA.execute(f"cd /tmp && {env} /root/{test} -test.v -test.count=1 -test.timeout=20m -test.run '{only}' 2>&1", timeout=1500)
    hostA.log(f"=== {test} (exit {status}) ===\n{out}")
    if status != 0 or "--- SKIP" in out or "--- PASS" not in out:
        failed.append(test)
# The kernel's own word for the aes256k key: libceph's CEPH_MAX_KEY_LEN.
hostA.log("dmesg: " + hostA.succeed("dmesg | grep libceph | tail -5"))
hostA.succeed("dmesg | grep -q 'libceph: secret too big 32'")
assert not failed, f"failed: {failed}"
