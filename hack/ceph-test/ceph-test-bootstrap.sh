# shellcheck shell=bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# ceph-test-bootstrap: a single-node Ceph cluster for tests. One mon (or one
# per port in $MON_PORTS: a, b, c, ...), one mgr, $OSDS OSDs on file-backed
# BlueStore devices, and one replicated pool of size 1 with the rbd application. It writes ceph.conf and the admin keyring
# to $CEPH_OUT, then $CEPH_OUT/ready, and runs until a daemon exits.
# Wrapped by writeShellApplication (flake.nix): bash, errexit, nounset,
# pipefail.

: "${CEPH_OUT:=/out}"              # bind mount the harness reads
: "${CEPH_DATA:=/var/lib/ceph}"    # must support O_DIRECT: not tmpfs
: "${MON_IP:=127.0.0.1}"
: "${MON_PORT:=3300}"              # msgr2 only
: "${MON_PORTS:=$MON_PORT}"         # one mon per port; a quorum needs most
: "${CEPH_POOL:=rbd}"
: "${OSDS:=1}"
: "${OSD_SIZE_BYTES:=8589934592}"  # 8 GiB, a sparse file, for each OSD
: "${EXTRA_CONF:=}"                # more lines for the daemons' [global]

CONF="$CEPH_DATA/ceph.conf"
FSID="$(cat /proc/sys/kernel/random/uuid)"
# The mons: names a, b, c, ... and their addresses.
letters=(a b c d e f g)
MON_NAMES=()
MON_ADDRS=()
for port in $MON_PORTS; do
  MON_NAMES+=("${letters[${#MON_NAMES[@]}]}")
  MON_ADDRS+=("[v2:$MON_IP:$port]")
done
MON_ADDR="$(IFS=,; echo "${MON_ADDRS[*]}")"

rm -rf "$CEPH_DATA"/{mon,mgr,osd,run,log,tmp}
mkdir -p "$CEPH_DATA"/{mon,mgr/ceph-x,osd/ceph-0,run,log,tmp} "$CEPH_OUT"
rm -f "$CEPH_OUT/ready"

# bluestore_block_path stays unset: mkfs symlinks $osd_data/block to it, so
# pointing it at $osd_data/block loops (ELOOP). Unset, mkfs creates the sparse
# file $osd_data/block of bluestore_block_size.
cat >"$CONF" <<CONF
[global]
fsid = $FSID
mon_host = $MON_ADDR
mon_initial_members = $(IFS=,; echo "${MON_NAMES[*]}")
auth_cluster_required = cephx
auth_service_required = cephx
auth_client_required = cephx
auth_allow_insecure_global_id_reclaim = false
ms_bind_msgr1 = false
ms_bind_msgr2 = true
public_addr = $MON_IP
run_dir = $CEPH_DATA/run
admin_socket = $CEPH_DATA/run/\$cluster-\$name.asok
log_file = $CEPH_DATA/log/\$cluster-\$name.log
keyring = $CEPH_OUT/ceph.client.admin.keyring
osd_pool_default_size = 1
osd_pool_default_min_size = 1
osd_pool_default_pg_autoscale_mode = off
osd_crush_chooseleaf_type = 0
mon_allow_pool_size_one = true
mon_allow_pool_delete = true
mon_warn_on_pool_no_redundancy = false
mon_data_avail_warn = 1
mon_data_avail_crit = 0
mon_max_pg_per_osd = 1000
$EXTRA_CONF

[mon]
mon_data = $CEPH_DATA/mon/ceph-\$id
debug_auth = 5
keyring = $CEPH_DATA/mon/ceph-\$id/keyring

[mgr]
mgr_data = $CEPH_DATA/mgr/ceph-\$id
keyring = $CEPH_DATA/mgr/ceph-\$id/keyring

[osd]
osd_data = $CEPH_DATA/osd/ceph-\$id
keyring = $CEPH_DATA/osd/ceph-\$id/keyring
osd_objectstore = bluestore
bluestore_block_create = true
bluestore_block_size = $OSD_SIZE_BYTES
bluestore_block_db_create = false
bluestore_block_wal_create = false
osd_memory_target = 939524096
bluestore_cache_autotune = false
bluestore_cache_size = 134217728
osd_op_num_shards = 1
osd_op_num_threads_per_shard = 2
# Trim removed snapshots at once (the default sleeps seconds per object on
# an hdd, as the file-backed device counts): DeleteVolume's tests wait for it.
osd_snap_trim_sleep = 0
osd_snap_trim_sleep_hdd = 0
CONF

# What the monitor says of a start that failed. Later its log is of no use here.
started=
# shellcheck disable=SC2329 # the trap calls it
show_why() {
  local rc=$?
  if [ -n "$started" ] || [ "$rc" = 0 ]; then return; fi
  echo "ceph-test: not started (exit code $rc). The end of the log of mon.a:" >&2
  grep -v "unable to write to" "$CEPH_DATA/log/ceph-mon.a.log" | tail -n 60 >&2 || true
}
trap show_why EXIT

ceph=(ceph -c "$CONF" -n client.admin -k "$CEPH_OUT/ceph.client.admin.keyring")

# Keys: mon., client.admin (also in the mon's keyring so the mon knows it).
ceph-authtool --create-keyring "$CEPH_DATA/tmp/mon.keyring" --gen-key -n mon. --cap mon 'allow *' >/dev/null
ceph-authtool --create-keyring "$CEPH_OUT/ceph.client.admin.keyring" --gen-key -n client.admin \
  --cap mon 'allow *' --cap osd 'allow *' --cap mgr 'allow *' --cap mds 'allow *' >/dev/null
ceph-authtool "$CEPH_DATA/tmp/mon.keyring" --import-keyring "$CEPH_OUT/ceph.client.admin.keyring" >/dev/null

# The mons. Only mon.a ends the cluster when it exits: a test may stop the
# others ($CEPH_OUT/mon.<name>.pid holds each mon's pid).
monmap=(monmaptool --create --fsid "$FSID")
for i in "${!MON_NAMES[@]}"; do
  monmap+=(--addv "${MON_NAMES[$i]}" "${MON_ADDRS[$i]}")
done
"${monmap[@]}" "$CEPH_DATA/tmp/monmap" >/dev/null
pids=()
for i in "${!MON_NAMES[@]}"; do
  name="${MON_NAMES[$i]}"
  mkdir -p "$CEPH_DATA/mon/ceph-$name"
  ceph-mon -c "$CONF" --mkfs -i "$name" --monmap "$CEPH_DATA/tmp/monmap" --keyring "$CEPH_DATA/tmp/mon.keyring"
  cp "$CEPH_DATA/tmp/mon.keyring" "$CEPH_DATA/mon/ceph-$name/keyring"
  ceph-mon -c "$CONF" -i "$name" --public-addrv "${MON_ADDRS[$i]}" -f &
  echo $! >"$CEPH_OUT/mon.$name.pid"
  if [ "$i" = 0 ]; then pids+=($!); fi
done

# Wait for the mons to answer: a quorum.
for _ in $(seq 60); do
  "${ceph[@]}" --connect-timeout 2 mon stat >/dev/null 2>&1 && break
  sleep 1
done
"${ceph[@]}" --connect-timeout 5 mon stat >/dev/null

# mgr.x
"${ceph[@]}" auth get-or-create mgr.x mon 'allow profile mgr' osd 'allow *' mds 'allow *' \
  -o "$CEPH_DATA/mgr/ceph-x/keyring"
ceph-mgr -c "$CONF" -i x -f &
pids+=($!)

# osd.0, osd.1, ..., each on a file-backed BlueStore device ($osd_data/block, created
# by --mkfs).
for _ in $(seq "$OSDS"); do
  OSD_UUID="$(cat /proc/sys/kernel/random/uuid)"
  OSD_SECRET="$(ceph-authtool --gen-print-key)"
  OSD_ID="$(echo "{\"cephx_secret\": \"$OSD_SECRET\"}" | "${ceph[@]}" osd new "$OSD_UUID" -i -)"
  OSD_DIR="$CEPH_DATA/osd/ceph-$OSD_ID"
  mkdir -p "$OSD_DIR"
  ceph-authtool --create-keyring "$OSD_DIR/keyring" --name "osd.$OSD_ID" --add-key "$OSD_SECRET" >/dev/null
  ceph-osd -c "$CONF" -i "$OSD_ID" --mkfs --osd-uuid "$OSD_UUID"
  ceph-osd -c "$CONF" -i "$OSD_ID" -f &
  pids+=($!)
done

# Wait for the OSDs to be up and in.
for _ in $(seq 120); do
  [ "$("${ceph[@]}" osd stat -f json | grep -o '"num_up_osds":[0-9]*' | cut -d: -f2)" = "$OSDS" ] && break
  sleep 1
done

# The test pool: size 1, the rbd application.
"${ceph[@]}" osd pool create "$CEPH_POOL" 32 32 replicated
"${ceph[@]}" osd pool set "$CEPH_POOL" size 1 --yes-i-really-mean-it
"${ceph[@]}" osd pool application enable "$CEPH_POOL" rbd
rbd -c "$CONF" -n client.admin -k "$CEPH_OUT/ceph.client.admin.keyring" pool init "$CEPH_POOL"

# What a client needs: fsid, mon_host, cephx, and the admin keyring.
cat >"$CEPH_OUT/ceph.conf" <<CONF
[global]
fsid = $FSID
mon_host = $MON_ADDR
auth_cluster_required = cephx
auth_service_required = cephx
auth_client_required = cephx
CONF
chmod 0644 "$CEPH_OUT/ceph.conf" "$CEPH_OUT/ceph.client.admin.keyring"
echo "$CEPH_POOL" >"$CEPH_OUT/pool"
touch "$CEPH_OUT/ready"
started=1
echo "ceph-test: ready (fsid $FSID, mon $MON_ADDR, pool $CEPH_POOL)"

trap 'kill "${pids[@]}" 2>/dev/null; wait' TERM INT
wait -n "${pids[@]}"
echo "ceph-test: a daemon exited" >&2
exit 1
