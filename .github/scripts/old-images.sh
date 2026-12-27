#!/usr/bin/env bash
# Deletes the old images of main from ghcr.io, for the workflow images:
#
#   old-images.sh list|delete NAME...   says which versions of these packages are old, or deletes them
#   old-images.sh select                the rule: reads the versions of one package, in the JSON of
#                                       GitHub's API, and prints ID, TAG and DATE of the old ones
#
# Old is a version whose tags are all short hashes of commits, and that is older than DAYS (30). The
# newest of them stays, as a repository may not change for a month. Everything else stays: a release
# (v0.1.0), a signature or attestation (sha256-...), and what has no tag, since an attestation of a
# release can be that.
#
# GH_TOKEN needs the right to write packages, and the admin role for them, which the repository has
# whose workflow made them.
set -euo pipefail
owner=${GITHUB_REPOSITORY_OWNER:-ectobase}

select_old() {
  # shellcheck disable=SC2016 # the variables are jq's
  jq -rs --argjson days "${DAYS:-30}" '
    add // []
    | map({id, created_at, tags: (.metadata.container.tags // [])})
    | map(select((.tags | length) > 0 and all(.tags[]; test("^[0-9a-f]{7}$"))))
    | sort_by(.created_at) | .[:-1][]
    | select((.created_at | fromdate) < now - $days * 86400)
    | "\(.id) \(.tags | join(",")) \(.created_at)"'
}

what=${1:-}
case $what in
select) select_old ;;
list | delete)
  shift
  failed=0
  for name in "$@"; do
    versions=orgs/$owner/packages/container/$name/versions
    if ! json=$(gh api --paginate "$versions?per_page=100"); then
      echo "::warning title=No versions::GitHub does not list those of $name. Nothing of it is deleted"
      failed=1
      continue
    fi
    old=$(select_old <<<"$json")
    if [ -z "$old" ]; then
      echo "$name: nothing is old"
      continue
    fi
    while read -r id tag date; do
      if [ "$what" = list ]; then
        echo "$name:$tag of $date is old"
      elif gh api -X DELETE "$versions/$id" --silent </dev/null; then
        echo "$name:$tag of $date is deleted"
      else
        echo "::warning title=Not deleted::$name:$tag of $date"
        failed=1
      fi
    done <<<"$old"
  done
  exit "$failed"
  ;;
*)
  sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0" >&2
  exit 2
  ;;
esac
