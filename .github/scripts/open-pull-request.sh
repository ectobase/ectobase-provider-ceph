#!/usr/bin/env bash
# Opens a pull request with the local commits BASE..HEAD, or updates the open one:
#
#   open-pull-request.sh BRANCH BASE TITLE BODY_FILE [LABEL...]
#
# BASE is a commit of main. GH_TOKEN is the token of the release GitHub App, so that CI runs on the
# pull request, and GitHub signs the commits (push-signed.sh). BRANCH belongs to the workflow that
# calls this, and is overwritten.
set -euo pipefail

branch=$1 base=$2 title=$3 body=$4
shift 4
repo=${GITHUB_REPOSITORY:?set GITHUB_REPOSITORY to owner/name}

# The commits are made on a temporary branch, and BRANCH moves to them in one step: an open pull
# request whose branch is back at main for a moment counts as merged.
run="$branch-${GITHUB_RUN_ID:?}"
gh api -X POST "repos/$repo/git/refs" -f ref="refs/heads/$run" -f sha="$base" --silent
trap 'gh api -X DELETE "repos/$repo/git/refs/heads/$run" --silent' EXIT
"$(dirname "$0")/push-signed.sh" "$run" "$base"
head=$(gh api "repos/$repo/git/ref/heads/$run" --jq .object.sha)
if gh api "repos/$repo/git/ref/heads/$branch" --silent 2>/dev/null; then
  gh api -X PATCH "repos/$repo/git/refs/heads/$branch" -f sha="$head" -F force=true --silent
else
  gh api -X POST "repos/$repo/git/refs" -f ref="refs/heads/$branch" -f sha="$head" --silent
fi

labels=()
for label in "$@"; do labels+=(--label "$label"); done
number=$(gh pr list --repo "$repo" --head "$branch" --state open --json number --jq '.[0].number // empty')
if [ -n "$number" ]; then
  gh pr edit "$number" --repo "$repo" --title "$title" --body-file "$body"
else
  gh pr create --repo "$repo" --base main --head "$branch" --title "$title" --body-file "$body" "${labels[@]}"
fi
