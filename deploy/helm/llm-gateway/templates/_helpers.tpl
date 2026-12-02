{{- define "llm-gateway.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "llm-gateway.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "llm-gateway.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
app.kubernetes.io/name: {{ include "llm-gateway.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "llm-gateway.selector" -}}
app.kubernetes.io/name: {{ include "llm-gateway.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "llm-gateway.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{- define "llm-gateway.secretName" -}}
{{- .Values.existingSecret | default (printf "%s-secrets" (include "llm-gateway.fullname" .)) -}}
{{- end -}}

{{/* Env shared by gateway and worker: secrets + Redis URL. */}}
{{- define "llm-gateway.commonEnv" -}}
{{- if or .Values.existingSecret .Values.secrets -}}
envFrom:
  - secretRef:
      name: {{ include "llm-gateway.secretName" . }}
{{- end }}
env:
  - name: REDIS_URL
{{- if .Values.redis.enabled }}
    value: redis://{{ include "llm-gateway.fullname" . }}-redis:6379/0
{{- else if .Values.externalRedis.existingSecret }}
    valueFrom:
      secretKeyRef:
        name: {{ .Values.externalRedis.existingSecret }}
        key: redis-url
{{- else }}
    value: {{ required "set redis.enabled=true or externalRedis.url" .Values.externalRedis.url | quote }}
{{- end }}
{{- end -}}

{{/* Final gateway config: user config + chart-managed listener and Redis settings. */}}
{{- define "llm-gateway.config" -}}
{{- $cfg := deepCopy .Values.config -}}
{{- $server := get $cfg "server" | default dict -}}
{{- $_ := set $server "addr" ":8080" -}}
{{- $_ := set $server "admin_addr" ":9091" -}}
{{- $_ := set $cfg "server" $server -}}
{{- $_ := set $cfg "redis" (dict "url" "${REDIS_URL}") -}}
{{- toYaml $cfg -}}
{{- end -}}
