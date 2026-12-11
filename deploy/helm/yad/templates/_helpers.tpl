{{- define "yad.name" -}}
{{- .Release.Name -}}
{{- end -}}

{{- define "yad.labels" -}}
app.kubernetes.io/name: yad
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "yad.addresses" -}}
{{- $root := index . 0 -}}
{{- $port := index . 1 -}}
{{- $name := include "yad.name" $root -}}
{{- $addresses := list -}}
{{- range $nodeIndex := until (int $root.Values.replicas) -}}
{{- $addresses = append $addresses (printf "%d=%s-%d.%s:%d" $nodeIndex $name $nodeIndex $name (int $port)) -}}
{{- end -}}
{{- join "," $addresses -}}
{{- end -}}
