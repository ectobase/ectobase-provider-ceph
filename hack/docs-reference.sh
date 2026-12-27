#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/docs-reference.sh: writes the help of each command of cmd/ to
# docs/reference/<command>.txt, which docs/reference/commands.md shows, and
# that of the volumeprovider's subcommands to <command>-<subcommand>.txt.
# --help prints no flags in this repository, so a test of each command adds
# them. Long lines are wrapped.
set -euo pipefail

bin=$(mktemp -d)
trap 'rm -r "$bin"' EXIT

# write FILE wraps its input into docs/reference/FILE.txt.
write() {
  expand -t 4 | awk '
    {
      match($0, /^ */); indent = substr($0, 1, RLENGTH); line = indent
      for (i = 1; i <= NF; i++) {
        if (length(line) > RLENGTH && length(line) + length($i) > 84) { sub(/ $/, "", line); print line; line = indent }
        line = line $i " "
      }
      sub(/ $/, "", line); print line
    }' > "docs/reference/$1.txt"
}

for dir in cmd/*/; do
  name=$(basename "$dir")
  # Not with go run: it also prints what it downloads.
  go build -o "$bin/$name" "./$dir"
  ECTOBASE_FLAG_REFERENCE=$bin/flags go test -count=1 -run '^TestFlagReference$' "./$dir" > /dev/null
  { "$bin/$name" --help 2>&1; echo; cat "$bin/flags"; } | write "$name"
done
for sub in register fence volume; do
  "$bin/ectobase-ceph-volumeprovider" "$sub" --help 2>&1 | write "ectobase-ceph-volumeprovider-$sub"
done
