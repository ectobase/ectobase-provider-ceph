#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/dev-workspace.sh MODULE...: writes ../go.work, in the directory that
# holds the ectobase checkouts, using each MODULE (a directory relative to
# it) that has a go.mod: local multi-repo work builds against the sibling
# checkouts. No repository tracks it; GOWORK=off builds without it, and the
# Nix builds never see it.
set -euo pipefail

root=$(cd .. && pwd)
version=$(sed -n 's/^go //p' go.mod)
uses=()
for m in "$@"; do
  if [ -f "$root/$m/go.mod" ]; then
    uses+=("./$m")
  fi
done
{
  echo "// Written by make dev-workspace: the sibling checkouts, for local"
  echo "// multi-repo work. Untracked; GOWORK=off builds without it."
  echo "go $version"
  echo
  echo "use ("
  for u in "${uses[@]}"; do
    printf '\t%s\n' "$u"
  done
  echo ")"
} > "$root/go.work"
echo "wrote $root/go.work: ${uses[*]}"
