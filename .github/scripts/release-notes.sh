#!/usr/bin/env bash
# Prints the section of the release notes that lists what was published and how to verify it:
#
#   release-notes.sh DIR IDENTITY REPOSITORY
#
# DIR has one JSON file for each: {"kind": "image"|"chart", "reference": ..., "subject": name@digest}.
# IDENTITY is the workflow that signed it, REPOSITORY its owner/name. The first line marks the
# section, so that the next run can replace it.
set -euo pipefail

dir=$1 identity=$2 repository=$3
subjects() { jq -rs --arg kind "$1" 'map(select(.kind == $kind)) | sort_by(.subject) | .[].subject' "$dir"/*.json; }

cat <<MD
<!-- what this release published -->
## Images

\`\`\`text
$(jq -rs 'map(select(.kind == "image")) | sort_by(.reference) | .[] | .reference + "@" + (.subject | split("@")[1])' "$dir"/*.json)
\`\`\`
MD
chart=$(subjects chart)
if [ -n "$chart" ]; then
  cat <<MD

## Chart

It uses the images of this release.

\`\`\`text
$(jq -r 'select(.kind == "chart") | .reference' "$dir"/*.json)
$chart
\`\`\`
MD
fi
example=$(subjects image | head -n 1)
cat <<MD

## Verify

The workflow of the release signed each of them by its digest, with [cosign](https://docs.sigstore.dev/cosign/):

\`\`\`sh
cosign verify $example \\
  --certificate-identity $identity \\
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
\`\`\`

GitHub has the attestations of where each was built and, for an image, of what is in it (SPDX):

\`\`\`sh
gh attestation verify oci://$example --repo $repository
gh attestation verify oci://$example --repo $repository \\
  --predicate-type https://spdx.dev/Document/v2.3
\`\`\`
MD
