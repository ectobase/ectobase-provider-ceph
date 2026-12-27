#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/test-load-modules.sh IMAGE: runs the chart's module-loading script
# (deploy/helm/ectobase-provider-ceph/files/load-modules.sh) in the
# volumeplugin image as its init container does, against a fake /sys/module:
#   - a module /sys/module has is skipped: no modprobe, which fails on NixOS
#     even for a loaded module;
#   - a module it lacks goes to modprobe (which finds no modules here);
#   - both hold with an empty directory over /nix/store
#     (volumeplugin.hostNixStore hides the image's store);
#   - on a NixOS host, modprobe resolves rbd and modinfo reads rbd and
#     libceph in the host's module tree, through a scratch /nix/store that
#     holds only the module tree's store paths (not the image's).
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
# in the host's module tree (volumeplugin.modulesPath), and its modinfo
# reads (decompresses) both modules, without loading them. /nix/store is
# a scratch store holding only the store paths the module tree links to
# (volumeplugin.hostNixStore on another host: its store lacks the image's
# paths), so the image's own store paths are hidden; the negative control
# checks that they are.
nixos=/run/booted-system/kernel-modules/lib/modules
if [ -d "$nixos" ]; then
  tree=$(readlink -f "$nixos")
  # The store paths the tree's symlinks lead to, and theirs in turn.
  links() { find "$@" -type l -printf '%l\n' | grep -o '^/nix/store/[^/]*' | sort -u; }
  paths=$(links "$tree")
  while :; do
    # shellcheck disable=SC2086,SC2046 # one path a word
    more=$(printf '%s\n' $paths $(links $paths) | sort -u)
    [ "$more" = "$paths" ] && break
    paths=$more
  done
  store=(--tmpfs /nix/store:ro)
  for p in $paths; do store+=(-v "$p:$p:ro"); done
  echo "scratch store: $(echo "$paths" | wc -l) store paths of the module tree"
  nixrun() {
    status=0
    out=$(docker run --rm --network none -v "$tree:/lib/modules:ro" "${store[@]}" "$@" 2>&1) || status=$?
  }

  # Negative control: the image's entrypoint is in its own store.
  nixrun "$image" --help
  [ "$status" != 0 ] || fail "the image's own store is visible through the scratch store"

  nixrun --entrypoint /opt/ectobase/bin/modprobe "$image" --show-depends rbd
  [ "$status" = 0 ] || fail "modprobe --show-depends rbd in the NixOS module tree"
  case $out in *ERROR*|*FATAL*) fail "modprobe --show-depends rbd in the NixOS module tree" ;; esac
  case $out in *libceph*) ;; *) fail "modprobe --show-depends rbd names no libceph" ;; esac
  for m in rbd libceph; do
    # kmod is modinfo by its name (busybox ash's exec -a).
    nixrun --entrypoint /opt/ectobase/bin/sh "$image" -c "exec -a modinfo /opt/ectobase/bin/kmod -F name $m"
    [ "$status" = 0 ] && [ "$out" = "$m" ] || fail "modinfo $m in the NixOS module tree (its file decompressed)"
  done
  echo "ok modprobe resolves rbd in the NixOS module tree, and modinfo reads rbd and libceph, through a scratch store"
fi
echo "ok load-modules.sh in $image"
