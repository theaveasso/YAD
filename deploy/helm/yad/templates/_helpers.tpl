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
{{- $statefulSet := index . 2 -}}
{{- $count := index . 3 -}}
{{- $service := include "yad.name" $root -}}
{{- $addresses := list -}}
{{- range $nodeIndex := until (int $count) -}}
{{- $addresses = append $addresses (printf "%d=%s-%d.%s:%d" $nodeIndex $statefulSet $nodeIndex $service (int $port)) -}}
{{- end -}}
{{- join "," $addresses -}}
{{- end -}}

{{- define "yad.controllerHTTP" -}}
{{- $service := include "yad.name" . -}}
{{- $addresses := list -}}
{{- range $nodeIndex := until (int .Values.controller.replicas) -}}
{{- $addresses = append $addresses (printf "%s-ctrl-%d.%s:%d" $service $nodeIndex $service (int $.Values.httpPort)) -}}
{{- end -}}
{{- join "," $addresses -}}
{{- end -}}
