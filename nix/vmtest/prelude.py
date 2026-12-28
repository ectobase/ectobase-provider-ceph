# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# The harness's helpers (nix/vmtest/prelude.py), prepended to every script.
import json
import shlex

CEPH_OUT = "/var/lib/ceph-test"


def ceph_ready(hosts):
    """Start the VMs, wait for the cluster, give every host the admin conf
    and keyring under /etc/ceph."""
    start_all()
    ceph.wait_until_succeeds(f"test -e {CEPH_OUT}/ready || systemctl is-failed -q ceph-test", timeout=600)
    ceph.succeed(f"test -e {CEPH_OUT}/ready")  # else it failed to start: see its log above
    conf = ceph.succeed(f"cat {CEPH_OUT}/ceph.conf")
    keyring = ceph.succeed(f"cat {CEPH_OUT}/ceph.client.admin.keyring")
    for h in hosts:
        h.wait_for_unit("multi-user.target")
        put(h, "/etc/ceph/ceph.conf", conf)
        put(h, "/etc/ceph/ceph.client.admin.keyring", keyring)
        h.succeed("ceph -s >/dev/null")


def put(m, path, content, mode="0644"):
    """Write content to path on machine m."""
    m.succeed(f"mkdir -p $(dirname {path}) && printf %s {shlex.quote(content)} > {path} && chmod {mode} {path}")


def caps(pool, ns, image, image_id, ro=False):
    """provider-ceph's rbdconn.Caps: an attachment's mon and osd caps."""
    read = "r class-read"
    rw = read if ro else "rwx"
    at = f"pool={pool} namespace={ns} object_prefix"
    osd = ", ".join([
        f'allow pool={pool} namespace="" object_prefix rbd_info class rbd metadata_list',
        f"allow {read} {at} rbd_directory",
        f"allow {read} {at} rbd_id.{image}",
        f"allow {rw} {at} rbd_header.{image_id}",
        f"allow {rw} {at} rbd_data.{image_id}.",
        f"allow {rw} {at} rbd_object_map.{image_id}",
    ])
    return "allow r", osd


def new_user(admin, name, pool, ns, image, ro=False):
    """Create client.<name> with an attachment's caps on pool/ns/image; return its key."""
    info = json.loads(admin.succeed(f"rbd info --format json {pool}/{ns}/{image}"))
    mon, osd = caps(pool, ns, image, info["id"], ro)
    admin.succeed(f"ceph auth get-or-create client.{name} mon {shlex.quote(mon)} osd {shlex.quote(osd)} >/dev/null")
    return admin.succeed(f"ceph auth print-key client.{name}").strip()
