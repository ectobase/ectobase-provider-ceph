# The Kubernetes 1.33 JSON schemas kubeconform validates the charts
# against (only that version's directory of the repository).
{ fetchgit }:
fetchgit {
  url = "https://github.com/yannh/kubernetes-json-schema";
  rev = "8f3a9bddccbbf525cf0ec3580f752659011e1fa8";
  sparseCheckout = [ "v1.33.0-standalone-strict" ];
  hash = "sha256-TLtH5hjN4MGfBvufRu1QtlsCsVhSwZTfg5GTc3seIM0=";
}
