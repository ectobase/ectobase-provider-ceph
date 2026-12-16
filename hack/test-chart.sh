#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/test-chart.sh CHART NAMESPACE GOLDEN: lints the chart and renders
# it with its default values (unless SKIP_DEFAULTS=1) and with each
# ci/*-values.yaml, validates every render against the Kubernetes 1.33
# schemas with kubeconform ($ECTOBASE_K8S_SCHEMAS, set by the dev shell),
# and compares the render of ci/GOLDEN-values.yaml with
# deploy/helm/testdata/<chart>.golden.yaml; UPDATE_GOLDEN=1 rewrites it.
# Kinds the schemas lack are skipped: CustomResourceDefinition (missing
# from the 1.33 strict schemas) and cert-manager's.
set -euo pipefail

chart=${1:?usage: hack/test-chart.sh CHART NAMESPACE GOLDEN}
namespace=${2:?usage: hack/test-chart.sh CHART NAMESPACE GOLDEN}
golden_values=$chart/ci/${3:?usage: hack/test-chart.sh CHART NAMESPACE GOLDEN}-values.yaml
schemas=${ECTOBASE_K8S_SCHEMAS:?the Kubernetes JSON schemas: run this in the dev shell}
name=$(basename "$chart")
golden=deploy/helm/testdata/$name.golden.yaml
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

sets=()
[ "${SKIP_DEFAULTS:-}" = 1 ] || sets+=("")
for f in "$chart"/ci/*-values.yaml; do sets+=("$f"); done

renders=()
for i in "${!sets[@]}"; do
  values=()
  [ -n "${sets[$i]}" ] && values=(-f "${sets[$i]}")
  helm lint --strict "$chart" "${values[@]}" >/dev/null
  helm template "$name" "$chart" --namespace "$namespace" --include-crds "${values[@]}" > "$tmp/$i.yaml"
  renders+=("$tmp/$i.yaml")
done
kubeconform -strict -summary -kubernetes-version 1.33.0 \
  -schema-location "$schemas/{{.NormalizedKubernetesVersion}}-standalone{{.StrictSuffix}}/{{.ResourceKind}}{{.KindSuffix}}.json" \
  -skip CustomResourceDefinition,Certificate,Issuer \
  "${renders[@]}"

helm template "$name" "$chart" --namespace "$namespace" -f "$golden_values" > "$tmp/golden.yaml"
if [ "${UPDATE_GOLDEN:-}" = 1 ]; then
  mkdir -p "$(dirname "$golden")"
  cp "$tmp/golden.yaml" "$golden"
  echo "wrote $golden"
elif ! diff -u "$golden" "$tmp/golden.yaml"; then
  echo "$golden differs from the chart's render: check the diff, then make chart-golden" >&2
  exit 1
fi
