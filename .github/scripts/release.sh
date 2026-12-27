#!/usr/bin/env bash
# The steps of a release that need no secrets, for the workflow release and for a try by hand:
#
#   release.sh image NAME TAG DIR        builds the flake's image-NAME as an OCI layout, DIR/oci,
#                                        with its SBOM, DIR/sbom.spdx.json
#   release.sh push-image DIR REPOSITORY TAG
#                                        pushes that layout with its digest
#   release.sh chart TAG DIR             packages the chart for the images of TAG, DIR/<chart>.tgz
#   release.sh push-chart DIR REGISTRY   pushes it, such as to oci://ghcr.io/ectobase/charts
#
#   release.sh images [REGISTRY]         builds all images of the commit, for the workflow images, and
#                                        pushes them with the names and the tag that the flake gives
#                                        them, or to REGISTRY. Prints their references
#
# The others print the digest last. The pushes use the login of docker login. PLAIN_HTTP=true is for a
# registry on this machine.
set -euo pipefail
cd "$(dirname "$0")/../.."
chart=$(dirname deploy/helm/*/Chart.yaml) # there is one

tool() { nix shell --inputs-from . "nixpkgs#$1" --command "${@:2}"; }

case ${1:-} in
image)
  name=$2 tag=$3 dir=$4
  mkdir -p "$dir"
  nix build --print-build-logs -o "$dir/image" ".#image-$name"
  tool skopeo skopeo --insecure-policy copy --quiet "docker-archive:$dir/image" "oci:$dir/oci:$tag"
  # The Go modules of the binary, from its build information, and the packages of the image.
  tool syft syft scan --quiet --source-name "$name" --source-version "$tag" "oci-dir:$dir/oci" -o "spdx-json=$dir/sbom.spdx.json"
  jq -r '.manifests[0].digest' "$dir/oci/index.json"
  ;;
push-image)
  dir=$2 repository=$3 tag=$4
  flags=()
  if [ "${PLAIN_HTTP:-}" = true ]; then flags=(--dest-tls-verify=false); fi
  tool skopeo skopeo --insecure-policy copy --quiet --preserve-digests "${flags[@]}" --digestfile "$dir/digest" "oci:$dir/oci:$tag" "docker://$repository:$tag"
  if [ "$(cat "$dir/digest")" != "$(jq -r '.manifests[0].digest' "$dir/oci/index.json")" ]; then
    echo "$repository:$tag has the digest $(cat "$dir/digest"), not that of the build" >&2
    exit 1
  fi
  cat "$dir/digest"
  ;;
chart)
  tag=$2 dir=$3
  mkdir -p "$dir"
  tool kubernetes-helm helm package "$chart" --version "${tag#v}" --app-version "$tag" --destination "$dir" >&2
  echo "sha256:$(sha256sum "$dir"/*.tgz | cut -d ' ' -f 1)"
  ;;
push-chart)
  dir=$2 registry=$3
  flags=()
  if [ "${PLAIN_HTTP:-}" = true ]; then flags=(--plain-http); fi
  tool kubernetes-helm helm push "${flags[@]}" "$dir"/*.tgz "$registry" 2>&1 | tee "$dir/push.log" >&2
  digest=$(sed -n 's/^Digest: *\(sha256:[0-9a-f]\{64\}\)$/\1/p' "$dir/push.log")
  if [ -z "$digest" ]; then
    echo "helm push named no digest" >&2
    exit 1
  fi
  echo "$digest"
  ;;
images)
  # The flake has the names and the tag, which is the short hash of the commit.
  # shellcheck disable=SC2016 # Nix expands it
  images=$(nix eval --json .#packages.x86_64-linux --apply 'p: map (attr: { inherit attr; reference = "${p.${attr}.imageName}:${p.${attr}.imageTag}"; })
    (builtins.filter (attr: builtins.substring 0 6 attr == "image-") (builtins.attrNames p))')
  if jq -e 'any(.reference | test(":[0-9a-f]{7}$") | not)' <<<"$images" >/dev/null; then
    echo "no commit: $(jq -r '.[0].reference' <<<"$images"). Commit your changes first" >&2
    exit 1
  fi
  mapfile -t outputs < <(jq -r '.[] | ".#" + .attr' <<<"$images")
  nix build --no-link --print-build-logs "${outputs[@]}"
  flags=()
  if [ "${PLAIN_HTTP:-}" = true ]; then flags=(--dest-tls-verify=false); fi
  while read -r attr reference; do
    if [ -n "${2:-}" ]; then reference=$2/${reference##*/}; fi
    archive=$(nix build --no-link --print-out-paths ".#$attr")
    tool skopeo skopeo --insecure-policy copy --quiet --retry-times 3 "${flags[@]}" "docker-archive:$archive" "docker://$reference" </dev/null
    echo "$reference"
  done < <(jq -r '.[] | "\(.attr) \(.reference)"' <<<"$images")
  ;;
*)
  sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "$0" >&2
  exit 2
  ;;
esac
