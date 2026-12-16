#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/bump-core.sh REV PACKAGE: requires github.com/ectobase/ectobase and
# github.com/ectobase/ectobase/eri at core's commit REV (pushed to
# github.com/ectobase/ectobase: the Go proxy fetches it), as pseudo-versions,
# tidies go.mod and go.sum, and updates nix/vendor-hash from PACKAGE.
set -euo pipefail

rev=${1:?usage: hack/bump-core.sh REV PACKAGE}
package=${2:?usage: hack/bump-core.sh REV PACKAGE}
export GOWORK=off GOFLAGS=
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
version=$(cd "$tmp" && go list -m -f '{{.Version}}' "github.com/ectobase/ectobase@${rev}")
go mod edit \
  -require="github.com/ectobase/ectobase@${version}" \
  -require="github.com/ectobase/ectobase/eri@${version}"
go mod tidy
hack/update-vendor-hash.sh "$package"
echo "core: ${version}"
