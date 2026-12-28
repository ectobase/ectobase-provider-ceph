#!/usr/bin/env bash
# Trial only: who holds the disks on a hosted runner.
systemctl is-active multipathd.service multipathd.socket udisks2.service snapd.service lvm2-monitor.service
while sleep 3; do
  for b in /sys/block/rbd* /sys/block/dm-*; do
    [ -e "$b" ] || continue
    n=${b##*/}
    who=
    for f in /proc/[0-9]*/fd/*; do
      [ "$(readlink "$f" 2>/dev/null)" = "/dev/$n" ] || continue
      p=${f#/proc/}
      who="$who $(cat "/proc/${p%%/*}/comm" 2>/dev/null)"
    done
    echo "DIAG $(date +%T) $n name=$(cat "$b/dm/name" 2>/dev/null) uuid=$(cut -c1-12 "$b/dm/uuid" 2>/dev/null) holders=$(command ls "$b/holders" | tr '\n' ',') open-by=$who"
  done
done
