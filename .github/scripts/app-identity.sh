#!/usr/bin/env bash
# Makes the bot of the GitHub App SLUG the author of the commits that follow in this checkout:
#
#   app-identity.sh SLUG
set -euo pipefail

id=$(gh api "/users/$1%5Bbot%5D" --jq .id)
git config user.name "$1[bot]"
git config user.email "$id+$1[bot]@users.noreply.github.com"
