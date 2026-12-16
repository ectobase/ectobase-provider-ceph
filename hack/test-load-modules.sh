#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/test-load-modules.sh IMAGE: runs the chart's module-loading script
# (deploy/helm/ectobase-provider-ceph/files/load-modules.sh) in the
# volumenode image as its init container does, against a fake /sys/module:
#   - a module /sys/module has is skipped: no modprobe, which fails on NixOS
#     even for a loaded module;
#   - a module it lacks goes to modprobe (which finds no modules here);
#   - both hold with an empty directory over /nix/store
#     (volumenode.hostNixStore hides the image's store);
#   - on a NixOS host, modprobe resolves rbd in the host's module tree.
set -euo pipefail

image=${1:?usage: hack/test-load-modules.sh IMAGE}
script=deploy/helm/ectobase-provider-ceph/files/load-modules.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
[ -f "$script" ] || { echo "$script is missing" >&2; exit 1; }
mkdir -p "$tmp/loaded/rbd" "$tmp/none" "$tmp/store"

# run SYS_MODULE [docker args...]: the init container's command, its
# output and status in $out and $status.
run() {
  local sys=$1
  shift
  status=0
  out=$(docker run --rm --network none -v "$PWD/$script:/load-modules.sh:ro" -v "$sys:/sys/module:ro" "$@" \
    --entrypoint /opt/ectobase/bin/sh "$image" /load-modules.sh rbd 2>&1) || status=$?
}
fail() { echo "FAIL: $*: status $status, output: $out" >&2; exit 1; }

for store in "" "-v $tmp/store:/nix/store:ro"; do
  # shellcheck disable=SC2086
  run "$tmp/loaded" $store
  [ "$status" = 0 ] || fail "a loaded rbd${store:+ (host store)}"
  case $out in *modprobe*) fail "a loaded rbd went to modprobe${store:+ (host store)}" ;; esac
  # shellcheck disable=SC2086
  run "$tmp/none" $store
  [ "$status" != 0 ] || fail "a missing rbd${store:+ (host store)} succeeded without modules"
  case $out in *"modprobe: "*) ;; *) fail "a missing rbd did not reach modprobe${store:+ (host store)}" ;; esac
done

# On a NixOS host: the image's modprobe resolves rbd and its dependencies
# in the host's module tree (volumenode.modulesPath) through the host's
# /nix/store (volumenode.hostNixStore), without loading them.
nixos=/run/booted-system/kernel-modules/lib/modules
if [ -d "$nixos" ]; then
  status=0
  out=$(docker run --rm --network none -v "$nixos:/lib/modules:ro" -v /nix/store:/nix/store:ro \
    --entrypoint /opt/ectobase/bin/modprobe "$image" --show-depends rbd 2>&1) || status=$?
  [ "$status" = 0 ] || fail "modprobe --show-depends rbd in the NixOS module tree"
  case $out in *ERROR*|*FATAL*) fail "modprobe --show-depends rbd in the NixOS module tree" ;; esac
  case $out in *libceph*) ;; *) fail "modprobe --show-depends rbd names no libceph" ;; esac
  echo "ok modprobe resolves rbd in the NixOS module tree"
fi
echo "ok load-modules.sh in $image"
