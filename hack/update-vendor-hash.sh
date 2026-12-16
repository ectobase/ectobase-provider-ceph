#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/update-vendor-hash.sh PACKAGE: sets nix/vendor-hash to the hash of
# the Go modules go.mod and go.sum name. It builds PACKAGE's vendor
# directory (.#PACKAGE.goModules) with a fake hash, takes the hash Nix got,
# and builds it again with that; on failure the old hash is put back.
# Flakes see git's files only: nix/vendor-hash, go.mod and go.sum must be
# tracked (git add a new one first).
set -euo pipefail

package=${1:?usage: hack/update-vendor-hash.sh PACKAGE}
old=$(cat nix/vendor-hash)
trap 'echo "$old" > nix/vendor-hash' ERR
echo "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=" > nix/vendor-hash
if out=$(nix build --no-link ".#${package}.goModules" 2>&1); then
  echo "the fake vendor hash matched: is nix/vendor-hash read?" >&2
  false
fi
hash=$(printf '%s\n' "$out" | sed -n 's/^[[:space:]]*got:[[:space:]]*\(sha256-[A-Za-z0-9+/=]*\)$/\1/p' | head -n 1)
if [ -z "$hash" ]; then
  printf '%s\n' "$out" >&2
  false
fi
echo "$hash" > nix/vendor-hash
nix build --no-link ".#${package}.goModules"
echo "nix/vendor-hash: $hash"
