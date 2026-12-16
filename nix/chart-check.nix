# hack/test-chart.sh in the sandbox: lint, render, kubeconform and the
# golden file, offline.
{ runCommand, kubernetes-helm, kubeconform, k8sSchemas, src, chart, namespace, golden, skipDefaults ? false }:
runCommand "chart-check-${baseNameOf chart}" {
  nativeBuildInputs = [ kubernetes-helm kubeconform ];
  ECTOBASE_K8S_SCHEMAS = k8sSchemas;
  SKIP_DEFAULTS = if skipDefaults then "1" else "";
} ''
  cp -r ${src} src
  chmod -R u+w src
  cd src
  export HOME=$TMPDIR
  bash hack/test-chart.sh ${chart} ${namespace} ${golden}
  touch $out
''
