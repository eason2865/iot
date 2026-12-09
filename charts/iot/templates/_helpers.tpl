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
