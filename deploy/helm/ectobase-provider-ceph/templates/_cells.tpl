{{- /*
The cells a provider serves directly, which the Ceph and the evpn chart have
alike, kept the same by hand: the file of --cells-config, each cell's Secret as
files, and what the provider may connect to. The binary reads the file with
core's pkg/providercell; the refusals here are the mistakes a template can see.
Overlapping ranges are not among them: the binary refuses those at its start.
*/ -}}

{{/* The file of --cells-config, checked: (list <cells> "<their value>").
Each cell's kubeconfig is its Secret's, mounted by ectobase.cellMounts. */}}
{{- define "ectobase.cellsConfig" -}}
{{- $value := index . 1 -}}
{{- $cells := list -}}
{{- $seen := dict -}}
{{- range $i, $c := index . 0 -}}
{{- $at := printf "%s[%d]" $value $i -}}
{{- $name := toString ($c.name | default "") -}}
{{- if not $name }}{{ fail (printf "%s.name is required: the name of its ComputeCell" $at) }}{{ end -}}
{{- if or (gt (len $name) 58) (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $name)) }}{{ fail (printf "%s.name %q is no ComputeCell's name" $at $name) }}{{ end -}}
{{- $at = printf "%s (%s)" $at $name -}}
{{- $uid := toString ($c.uid | default "") -}}
{{- if not $uid }}{{ fail (printf "%s: uid is required: the UID of its ComputeCell in central (kubectl get computecell %s -o jsonpath={.metadata.uid})" $at $name) }}{{ end -}}
{{- if not $c.hostRanges }}{{ fail (printf "%s: hostRanges is required: the ranges of its hosts' storage addresses, as in the ComputeCell's spec.hostRanges" $at) }}{{ end -}}
{{- if not (kindIs "slice" $c.hostRanges) }}{{ fail (printf "%s: hostRanges must be a list" $at) }}{{ end -}}
{{- if not $c.kubeconfigSecret }}{{ fail (printf "%s: kubeconfigSecret is required: the Secret with the kubeconfig of the cell's API" $at) }}{{ end -}}
{{- $unique := list (printf "name %s" $name) (printf "uid %s" $uid) -}}
{{- range $c.hostRanges -}}
{{- if not (regexMatch "^[0-9a-fA-F.:]+/[0-9]+$" (toString .)) }}{{ fail (printf "%s: host range %q is no prefix, such as 10.1.0.0/24" $at (toString .)) }}{{ end -}}
{{- $unique = append $unique (printf "host range %s" .) -}}
{{- end -}}
{{- range $unique -}}
{{- if hasKey $seen . }}{{ fail (printf "%s and %s have the same %s" (get $seen .) $at .) }}{{ end -}}
{{- $_ := set $seen . $at -}}
{{- end -}}
{{- $cells = append $cells (dict "name" $name "uid" $uid "hostRanges" $c.hostRanges "kubeconfig" (printf "/etc/ectobase/cells/%s/kubeconfig" $name)) -}}
{{- end -}}
{{- toYaml (dict "cells" $cells) -}}
{{- end -}}

{{/* The volumeMounts of --cells-config and the cells' Secrets: <cells>. */}}
{{- define "ectobase.cellMounts" -}}
- name: cells-config
  mountPath: /etc/ectobase/cells-config
  readOnly: true
{{- range . }}
- name: cell-{{ .name }}
  mountPath: /etc/ectobase/cells/{{ .name }}
  readOnly: true
{{- end }}
{{- end -}}

{{/* Their volumes: (list <cells> "<the ConfigMap>"). A Secret is optional, so
that a cell whose Secret is missing stops that cell alone: the pod starts, and
finds the kubeconfig once it is there. */}}
{{- define "ectobase.cellVolumes" -}}
- name: cells-config
  configMap:
    name: {{ index . 1 }}
{{- range index . 0 }}
- name: cell-{{ .name }}
  secret:
    secretName: {{ .kubeconfigSecret }}
    defaultMode: 0440
    optional: true
{{- end }}
{{- end -}}

{{/* A NetworkPolicy's egress rules: each cell's API, and egressPolicy.others:
(list <cells> "<their value>" <others>). */}}
{{- define "ectobase.cellEgress" -}}
{{- $value := index . 1 -}}
{{- range $i, $c := index . 0 }}
{{- $api := $c.api | default dict }}
{{- if not (and $api.cidr $api.port) }}{{ fail (printf "%s[%d]: api.cidr and api.port are required with egressPolicy.enabled: where the cell's API is" $value $i) }}{{ end }}
- to:
    - ipBlock:
        cidr: {{ $api.cidr }}
  ports:
    - port: {{ $api.port }}
{{- end }}
{{- if not (index . 2) }}{{ fail "egressPolicy.others is required with egressPolicy.enabled: the policy cuts the provider off from everything it does not list, central and the backend included" }}{{ end }}
{{ toYaml (index . 2) }}
{{- end -}}

{{/* "true" when <value> is true, else "": (list <value> "<its name>"). It
must be a bool: a string such as "false" (--set-string) is truthy in a
template. */}}
{{- define "ectobase.bool" -}}
{{- $v := index . 0 -}}
{{- if not (kindIs "bool" $v) }}{{ fail (printf "%s must be true or false (a bool), not the %s %q" (index . 1) (kindOf $v) (toString $v)) }}{{ end -}}
{{- if $v }}true{{ end -}}
{{- end -}}
