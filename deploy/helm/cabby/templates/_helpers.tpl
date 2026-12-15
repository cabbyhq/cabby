{{/* Release names can start with digits and have up to 53 characters.
     Leave room for the internal Service's four-character suffix. */}}
{{- define "cabby.name" -}}
cabby-{{ .Release.Name }}
{{- end }}

{{- define "cabby.selector" -}}
app.kubernetes.io/name: cabby
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{- define "cabby.labels" -}}
{{ include "cabby.selector" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: cabby-{{ .Chart.Version }}
{{- end }}

{{- define "cabby.validate" -}}
{{- $s := .Values.shutdown -}}
{{- $remaining := sub $s.timeout (add $s.delay $s.drainWindow) -}}
{{- if or (lt $remaining 5) (lt (mul $remaining 5) (int $s.timeout)) -}}
{{- fail "shutdown.delay + drainWindow must leave at least 5 seconds and 20% of shutdown.timeout for cleanup" -}}
{{- end -}}
{{- $hpa := .Values.autoscaling -}}
{{- if and (has .Values.broker (list "memory" "sqlite")) (or $hpa.enabled (gt (int .Values.replicaCount) 1)) -}}
{{- fail "multiple replicas and autoscaling require broker redis, postgres or nats" -}}
{{- end -}}
{{- if and $hpa.enabled (gt (int $hpa.minReplicas) (int $hpa.maxReplicas)) -}}
{{- fail "autoscaling.minReplicas must not exceed maxReplicas" -}}
{{- end -}}
{{- if and $hpa.enabled (not (dig "requests" "cpu" "" .Values.resources)) -}}
{{- fail "CPU autoscaling requires resources.requests.cpu" -}}
{{- end -}}
{{- if and .Values.metrics.serviceMonitor.enabled (not .Values.metrics.enabled) -}}
{{- fail "ServiceMonitor requires metrics.enabled" -}}
{{- end -}}
{{- $pdb := .Values.podDisruptionBudget -}}
{{- if $pdb.enabled -}}
{{- $minPods := ternary (int $hpa.minReplicas) (int .Values.replicaCount) $hpa.enabled -}}
{{- if le $minPods (int $pdb.minAvailable) -}}
{{- fail "podDisruptionBudget.minAvailable must be less than the minimum replica count" -}}
{{- end -}}
{{- end -}}
{{- end }}
