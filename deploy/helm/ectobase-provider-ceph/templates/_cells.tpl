{{- /*
How a provider finds and reaches the cells it serves, which the Ceph and the evpn
chart have alike, kept the same by hand. Which cells there are it reads in central;
the flags are those of core's pkg/providercell.
*/ -}}

{{/* The ConfigMap in which the provider keeps the cells it knows, and the right
to read and update that one: (list $ "<component>" <its ServiceAccounts' names>).
The chart gives it no data, so an upgrade leaves what is in it. */}}
{{- define "ectobase.knownCells" -}}
{{- $root := index . 0 -}}
{{- $labels := include "ectobase.labels" (list $root (index . 1)) -}}
{{- $name := printf "%s-known-cells" $root.Release.Name -}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $name }}
  namespace: ectobase-providers
  labels:
    {{- $labels | nindent 4 }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ $name }}
  namespace: ectobase-providers
  labels:
    {{- $labels | nindent 4 }}
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    resourceNames: [{{ $name | quote }}]
    verbs: ["get", "update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ $name }}
  namespace: ectobase-providers
  labels:
    {{- $labels | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ $name }}
subjects:
{{- range index . 2 }}
  - kind: ServiceAccount
    name: {{ . }}
    namespace: ectobase-providers
{{- end }}
{{- end -}}

{{/* Fails when a cluster is there to ask (not with helm template) and the certificate
with which a provider reaches the cells will never be: without certManager.enabled its
Secret, with it the Issuer: (list $ "<the Secret>" "<enforcer>"). */}}
{{- define "ectobase.cellCertificateIsThere" -}}
{{- if lookup "v1" "Namespace" "" "kube-system" -}}
{{- if (index . 0).Values.certManager.enabled -}}
{{- if not (lookup "cert-manager.io/v1" "Issuer" "ectobase-providers" "ectobase-provider-ca") }}{{ fail "certManager.enabled needs the Issuer ectobase-provider-ca in ectobase-providers, which is not there: install core's central chart with its certManager.enabled first" }}{{ end -}}
{{- else if not (lookup "v1" "Secret" "ectobase-providers" (index . 1)) -}}
{{- fail (printf "the Secret %s is not in ectobase-providers: the provider reaches the cells with the certificate in it. Make it first (tls.crt and tls.key of the common name system:provider:%s and the organization ectobase:cell-providers, issued by the providers' CA), or set certManager.enabled" (index . 1) (index . 2)) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* The provider's certificate for every cell, of the Issuer that core's central
chart makes for the providers: (list $ "<component>" "<the Secret>" "<enforcer>"). */}}
{{- define "ectobase.cellCertificate" -}}
{{- $root := index . 0 -}}
{{- $cn := printf "system:provider:%s" (index . 3) -}}
{{- if gt (len $cn) 64 }}{{ fail (printf "the name %q of the certificate for the cells has more than 64 characters; a pool's name may have 37" $cn) }}{{ end -}}
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: {{ index . 2 }}
  namespace: ectobase-providers
  labels:
    {{- include "ectobase.labels" (list $root (index . 1)) | nindent 4 }}
spec:
  secretName: {{ index . 2 }}
  commonName: {{ $cn | quote }}
  subject:
    organizations: ["ectobase:cell-providers"]
  duration: 2160h
  usages: [digital signature, client auth]
  privateKey:
    algorithm: ECDSA
    size: 256
    rotationPolicy: Always
  revisionHistoryLimit: 2
  issuerRef:
    kind: Issuer
    name: ectobase-provider-ca
{{- end -}}

{{/* Sets the flags: (list $ $flags). */}}
{{- define "ectobase.cellFlags" -}}
{{- $flags := index . 1 -}}
{{- $_ := set $flags "known-cells" "/etc/ectobase/known-cells" -}}
{{- $_ := set $flags "known-cells-configmap" (printf "ectobase-providers/%s-known-cells" (index . 0).Release.Name) -}}
{{- $_ := set $flags "cell-certificate-dir" "/etc/ectobase/cell-certificate" -}}
{{- end -}}

{{/* Their volumeMounts. */}}
{{- define "ectobase.cellMounts" -}}
- name: known-cells
  mountPath: /etc/ectobase/known-cells
  readOnly: true
- name: cell-certificate
  mountPath: /etc/ectobase/cell-certificate
  readOnly: true
{{- end -}}

{{/* Their volumes: (list $ "<the Secret>"). The Secret is optional, so that the provider
starts without it, says that it is missing and exits, instead of a pod that waits. */}}
{{- define "ectobase.cellVolumes" -}}
- name: known-cells
  configMap:
    name: {{ (index . 0).Release.Name }}-known-cells
- name: cell-certificate
  secret:
    secretName: {{ index . 1 }}
    defaultMode: 0440
    optional: true
{{- end -}}

{{/* A NetworkPolicy's egress rules: egressPolicy.others. */}}
{{- define "ectobase.egress" -}}
{{- if not . }}{{ fail "egressPolicy.others is required with egressPolicy.enabled: the policy cuts the provider off from everything it does not list, central, the cells and the backend included" }}{{ end }}
{{- toYaml . }}
{{- end -}}

{{/* "true" when <value> is true, else "": (list <value> "<its name>"). It
must be a bool: a string such as "false" (--set-string) is truthy in a
template. */}}
{{- define "ectobase.bool" -}}
{{- $v := index . 0 -}}
{{- if not (kindIs "bool" $v) }}{{ fail (printf "%s must be true or false (a bool), not the %s %q" (index . 1) (kindOf $v) (toString $v)) }}{{ end -}}
{{- if $v }}true{{ end -}}
{{- end -}}
