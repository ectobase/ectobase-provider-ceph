{{- /*
The helpers every ectobase chart shares: core's chart holds the original,
the providers' charts a copy, kept the same by hand.
*/ -}}

{{/* The image of a component: (list $ "<image>"). */}}
{{- define "ectobase.image" -}}
{{- $root := index . 0 -}}
{{ $root.Values.image.registry }}/{{ index . 1 }}:{{ $root.Values.image.tag | default $root.Chart.AppVersion }}
{{- end -}}

{{/* A flags map as container args, sorted by name: an empty string or
list is left out, a list repeats its flag, a number is an integer; each arg
is quoted. */}}
{{- define "ectobase.flags" -}}
{{- range $name, $v := . }}
{{- if kindIs "slice" $v }}
{{- range $v }}
- {{ printf "--%s=%v" $name . | quote }}
{{- end }}
{{- else if kindIs "float64" $v }}
- {{ printf "--%s=%d" $name (int64 $v) | quote }}
{{- else if not (or (kindIs "invalid" $v) (eq (toString $v) "")) }}
- {{ printf "--%s=%v" $name $v | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/* Sets a flag that is "" to a default: (list $flags "<name>" "<value>"). */}}
{{- define "ectobase.default" -}}
{{- $flags := index . 0 -}}
{{- if eq (toString (get $flags (index . 1))) "" -}}
{{- $_ := set $flags (index . 1) (index . 2) -}}
{{- end -}}
{{- end -}}

{{/* Labels of a component: (list $ "<component>"). */}}
{{- define "ectobase.labels" -}}
{{- $root := index . 0 -}}
{{ include "ectobase.selectorLabels" . }}
app.kubernetes.io/name: {{ $root.Chart.Name }}
app.kubernetes.io/version: {{ $root.Values.image.tag | default $root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ $root.Release.Service }}
{{- end -}}

{{/* Selector labels of a component: (list $ "<component>"). */}}
{{- define "ectobase.selectorLabels" -}}
{{- $root := index . 0 -}}
app.kubernetes.io/instance: {{ $root.Release.Name }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end -}}
