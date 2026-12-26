{{- define "jobqueue.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 50 | trimSuffix "-" -}}
{{- end -}}
{{- end }}

{{/* The helpers below take (dict "root" $ "name" <component>). */}}
{{- define "jobqueue.selector" -}}
app.kubernetes.io/name: {{ .root.Chart.Name }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .name }}
{{- end }}

{{- define "jobqueue.labels" -}}
{{ include "jobqueue.selector" . }}
app.kubernetes.io/part-of: {{ .root.Chart.Name }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version }}
{{- end }}

{{- define "jobqueue.image" -}}
image: "{{ .root.Values.image.prefix }}jobqueue-{{ .name }}:{{ get (.root.Values.image.tags | default dict) .name | default .root.Values.image.tag }}"
imagePullPolicy: {{ .root.Values.image.pullPolicy }}
{{- end }}

{{/* No pod talks to the Kubernetes API, so none gets a token. */}}
{{- define "jobqueue.podDefaults" -}}
automountServiceAccountToken: false
enableServiceLinks: false
securityContext:
  runAsNonRoot: true
  # The images' user, as a number so the kubelet can check it is not root.
  runAsUser: 65532
  runAsGroup: 65532
  # Lets that user read the keys in mounted Secrets, which nobody else can.
  fsGroup: 65532
  seccompProfile: {type: RuntimeDefault}
{{- end }}

{{- define "jobqueue.containerSecurity" -}}
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities: {drop: [ALL]}
{{- end }}

{{- define "jobqueue.dbEnv" -}}
- {name: PGHOST, value: {{ .Values.database.host | quote }}}
- {name: PGPORT, value: {{ .Values.database.port | quote }}}
- {name: PGUSER, value: {{ .Values.database.user | quote }}}
- {name: PGDATABASE, value: {{ .Values.database.name | quote }}}
- {name: PGSSLMODE, value: {{ .Values.database.sslmode | quote }}}
{{- if .Values.database.caSecret }}
- {name: PGSSLROOTCERT, value: /etc/jobqueue/db-ca/ca.crt}
{{- end }}
- name: PGPASSWORD
  valueFrom:
    secretKeyRef: {name: {{ .Values.database.existingSecret | quote }}, key: {{ .Values.database.passwordKey | quote }}}
{{- end }}

{{- define "jobqueue.kafkaEnv" -}}
- {name: KAFKA_BROKERS, value: {{ .Values.kafka.brokers | quote }}}
- {name: KAFKA_TOPIC, value: {{ .Values.kafka.topic | quote }}}
- {name: KAFKA_GROUP, value: {{ .Values.kafka.group | quote }}}
- {name: KAFKA_REPLICATION, value: {{ .Values.kafka.replication | quote }}}
- {name: TLS_CA_FILE, value: /etc/jobqueue/tls/ca.crt}
- {name: TLS_CERT_FILE, value: /etc/jobqueue/tls/tls.crt}
- {name: TLS_KEY_FILE, value: /etc/jobqueue/tls/tls.key}
{{- end }}

{{/*
The Secrets a pod reads, as (dict "root" $ "tls" <Secret> "keys" (list ...)).
Only the named files are mounted, so a pod gets no key that it does not use.
*/}}
{{- define "jobqueue.volumeMounts" -}}
{{- if .tls }}
- {name: tls, mountPath: /etc/jobqueue/tls, readOnly: true}
{{- end }}
{{- if and .db .root.Values.database.caSecret }}
- {name: db-ca, mountPath: /etc/jobqueue/db-ca, readOnly: true}
{{- end }}
{{- end }}

{{- define "jobqueue.volumes" -}}
{{- if .tls }}
- name: tls
  secret:
    secretName: {{ .tls | quote }}
    defaultMode: 0440
    items:
      {{- range .keys }}
      - {key: {{ . }}, path: {{ . }}}
      {{- end }}
{{- end }}
{{- if and .db .root.Values.database.caSecret }}
- name: db-ca
  secret:
    secretName: {{ .root.Values.database.caSecret | quote }}
    defaultMode: 0440
    items: [{key: ca.crt, path: ca.crt}]
{{- end }}
{{- end }}
