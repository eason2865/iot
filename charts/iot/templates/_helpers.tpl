{{- define "iot.labels" -}}
app.kubernetes.io/name: iot
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: Helm
{{- end -}}

{{- define "iot.topologySpread" -}}
{{- if .root.Values.topologySpread.enabled }}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        app: {{ .app }}
  - maxSkew: 1
    topologyKey: topology.kubernetes.io/zone
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        app: {{ .app }}
{{- end }}
{{- end -}}

{{- define "iot.languageModelEnv" -}}
- name: LANGUAGE_MODEL_URL
  value: {{ .Values.languageModel.url | quote }}
- name: LANGUAGE_MODEL_NAME
  value: {{ .Values.languageModel.name | quote }}
{{- with .Values.languageModel.existingSecret }}
- name: LANGUAGE_MODEL_KEY
  valueFrom:
    secretKeyRef:
      name: {{ . | quote }}
      key: LANGUAGE_MODEL_KEY
{{- end }}
{{- end -}}

{{- define "iot.appImage" -}}
{{- default (printf "iot-app:%s" .Chart.AppVersion) .Values.images.app -}}
{{- end -}}

{{- define "iot.postgresPool" -}}
{{- $pool := index .root.Values.postgres.pools .name -}}
{{- if or (lt (int $pool.maxOpen) 1) (and (hasKey $pool "maxIdle") (or (lt (int $pool.maxIdle) 0) (gt (int $pool.maxIdle) (int $pool.maxOpen)))) -}}
{{- fail (printf "invalid postgres.pools.%s connection limits" .name) -}}
{{- end -}}
- name: POSTGRES_MAX_OPEN_CONNS
  value: {{ $pool.maxOpen | quote }}
{{- if hasKey $pool "maxIdle" }}
- name: POSTGRES_MAX_IDLE_CONNS
  value: {{ $pool.maxIdle | quote }}
{{- end }}
- name: POSTGRES_CONN_MAX_LIFETIME
  value: {{ default "30m" $pool.lifetime | quote }}
{{- end }}

{{- define "iot.kafkaSecrets" -}}
{{- $k := .Values.kafka }}
{{- if $k.existingSecret }}
{{- range $key := list "KAFKA_CA_PEM" "KAFKA_USERNAME" "KAFKA_PASSWORD" }}
- name: {{ $key }}
  valueFrom:
    secretKeyRef:
      name: {{ $k.existingSecret | quote }}
      key: {{ $key }}
      optional: {{ or (eq $key "KAFKA_CA_PEM") (not $k.sasl) (eq $k.sasl "MSK_IAM") }}
{{- end }}
{{- end }}
{{- end }}
