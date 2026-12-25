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

{{/* Sets the flags: (list $ $flags <whether it connects to the cells>). */}}
{{- define "ectobase.cellFlags" -}}
{{- $flags := index . 1 -}}
{{- $_ := set $flags "known-cells" "/etc/ectobase/known-cells" -}}
{{- $_ := set $flags "known-cells-configmap" (printf "ectobase-providers/%s-known-cells" (index . 0).Release.Name) -}}
{{- if index . 2 }}{{ $_ := set $flags "cell-certificate-dir" "/etc/ectobase/cell-certificate" }}{{ end -}}
{{- end -}}

{{/* Their volumeMounts: <whether it connects to the cells>. */}}
{{- define "ectobase.cellMounts" -}}
- name: known-cells
  mountPath: /etc/ectobase/known-cells
  readOnly: true
{{- if . }}
- name: cell-certificate
  mountPath: /etc/ectobase/cell-certificate
  readOnly: true
{{- end }}
{{- end -}}

{{/* Their volumes: (list $ "<the Secret, or empty>"). The Secret is optional: without
it the provider serves central, and the cells once it is there. */}}
{{- define "ectobase.cellVolumes" -}}
- name: known-cells
  configMap:
    name: {{ (index . 0).Release.Name }}-known-cells
{{- with index . 1 }}
- name: cell-certificate
  secret:
    secretName: {{ . }}
    defaultMode: 0440
    optional: true
{{- end }}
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
