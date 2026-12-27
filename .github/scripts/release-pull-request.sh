#!/usr/bin/env bash
# Checks that the release pull request NUMBER with the commit HEAD may be merged:
#
#   release-pull-request.sh NUMBER HEAD
#
# - The box "main has settled" of its description is ticked.
# - HEAD is one commit of release-please on the tip of main. "Update branch" makes a merge without
#   the release's changes, which this refuses.
# - The release workflow of that tip has finished, so release-please has nothing left to rebuild.
#
# It reads GitHub with GH_TOKEN, and runs in a checkout with the full history.
set -euo pipefail

number=$1 head=$2
repo=${GITHUB_REPOSITORY:?set GITHUB_REPOSITORY to owner/name}
# The bot of the release GitHub App, and the text of the box in release-please-config.json.
bot='^[0-9]+\+ectobase-releaser\[bot\]@users\.noreply\.github\.com$'
box="- [x] main has settled:"

failed=0
error() {
  echo "::error title=$1::$2"
  failed=1
}
body=$(gh api "repos/$repo/pulls/$number" --jq .body | tr -d '\r')
if ! grep -qiF -- "$box" <<<"$body"; then
  error "Box not ticked" "once the release workflow of main's tip has finished, tick the box \"main has settled\" in the description; the edit runs this check again"
fi

commit=$(gh api "repos/$repo/commits/$head" --jq '{author: .commit.author.email, parents: [.parents[].sha]}')
author=$(jq -r .author <<<"$commit")
parents=$(jq -r '.parents | join(" ")' <<<"$commit")
tip=$(gh api "repos/$repo/git/ref/heads/main" --jq .object.sha)
echo "$head by $author on $parents; main is at $tip"
if ! [[ $author =~ $bot ]] || [ "$(wc -w <<<"$parents")" != 1 ]; then
  error "Not release-please's commit" "the pull request has a commit that release-please did not make, such as a merge from Update branch; run the release workflow again to rebuild it"
elif [ "$parents" != "$tip" ]; then
  error "Older main" "the pull request was built on an older main; wait until release-please has rebuilt it, then mark it ready and tick the box again"
fi

status=$(gh api "repos/$repo/actions/workflows/release.yml/runs?event=push&head_sha=$tip" --jq '.workflow_runs | max_by(.run_number) | .status // empty')
if [ "$status" != completed ]; then
  error "Release workflow not finished" "the release workflow of main's tip $tip is ${status:-not started}; wait for it and run this check again"
fi

exit "$failed"
