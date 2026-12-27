#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/bump-core.sh REV PACKAGE: requires github.com/ectobase/ectobase and
# github.com/ectobase/ectobase/eri at core's commit REV (pushed to
# github.com/ectobase/ectobase: the Go proxy fetches it), as pseudo-versions,
# tidies go.mod and go.sum, moves the flake's input ectobase to the same
# commit, and updates nix/vendor-hash from PACKAGE.
#
# Both get the version that Go gives eri/, v0.0.0-<time>-<commit>, also at a
# release. For core itself Go would name the tag there, and later count from it
# (v0.1.1-0.<time>-<commit>), and no such version of eri/ exists: it has no tags.
set -euo pipefail

rev=${1:?usage: hack/bump-core.sh REV PACKAGE}
package=${2:?usage: hack/bump-core.sh REV PACKAGE}
export GOWORK=off GOFLAGS=
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
module=$(cd "$tmp" && go list -m -f '{{.Version}} {{.Origin.Hash}}' "github.com/ectobase/ectobase/eri@${rev}")
version=${module% *} commit=${module#* }
go mod edit \
  -require="github.com/ectobase/ectobase@${version}" \
  -require="github.com/ectobase/ectobase/eri@${version}"
go mod tidy
sed -i "s#\"github:ectobase/ectobase/[0-9a-f]\{40\}\"#\"github:ectobase/ectobase/${commit}\"#" flake.nix
grep -q "\"github:ectobase/ectobase/${commit}\"" flake.nix || { echo "flake.nix has no input github:ectobase/ectobase/<commit>" >&2; exit 1; }
nix flake lock
hack/update-vendor-hash.sh "$package"
echo "core: ${version}"
