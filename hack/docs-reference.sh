#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/docs-reference.sh: writes the help of each command of cmd/ to
# docs/reference/<command>.txt, which docs/reference/commands.md shows, and
# that of the volumeprovider's subcommands to <command>-<subcommand>.txt. Long
# lines are wrapped.
set -euo pipefail

bin=$(mktemp -d)
trap 'rm -r "$bin"' EXIT

# write FILE COMMAND... writes the help of COMMAND to docs/reference/FILE.txt.
write() {
  local file=$1 help
  shift
  help=$("$@" --help 2>&1)
  expand -t 4 <<<"$help" | awk '
    {
      match($0, /^ */); indent = substr($0, 1, RLENGTH); line = indent
      for (i = 1; i <= NF; i++) {
        if (length(line) > RLENGTH && length(line) + length($i) > 84) { sub(/ $/, "", line); print line; line = indent }
        line = line $i " "
      }
      sub(/ $/, "", line); print line
    }' > "docs/reference/$file.txt"
}

for dir in cmd/*/; do
  name=$(basename "$dir")
  # Not with go run: it also prints what it downloads.
  go build -o "$bin/$name" "./$dir"
  write "$name" "$bin/$name"
done
for sub in register fence volume; do
  write "ectobase-ceph-volumeprovider-$sub" "$bin/ectobase-ceph-volumeprovider" "$sub"
done
