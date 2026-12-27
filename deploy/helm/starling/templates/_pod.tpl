{{/* 同一镜像分别调用 serve 和 migrate up，配置与 Secret 按作业隔离。 */}}
{{- define "starling.pod" -}}
{{- $migrating := eq .role "migrate" -}}
{{- $v := .root.Values -}}
{{- $svc := include "starling.service" .name -}}
{{- $resources := get $v.workloadResources (include "starling.resourceKey" .name) | default $v.resources -}}
automountServiceAccountToken: false
enableServiceLinks: false
terminationGracePeriodSeconds: {{ ternary $v.connector.terminationGracePeriodSeconds 60 (eq .name "connector") }}
securityContext:
  runAsNonRoot: true
  runAsUser: 65532
  runAsGroup: 65532
  fsGroup: 65532
  seccompProfile:
    type: RuntimeDefault
{{- if $migrating }}
restartPolicy: Never
{{- else }}
{{- if and $v.dataPlanePriorityClass (has .name (list "connector" "processor")) }}
priorityClassName: {{ $v.dataPlanePriorityClass | quote }}
{{- end }}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        {{- include "starling.selector" . | nindent 8 }}
{{- if eq .name "connector" }}
affinity:
  podAntiAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      - topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{- include "starling.selector" . | nindent 12 }}
{{- end }}
{{- end }}
containers:
  - name: {{ .name }}
    image: {{ include "starling.image" . | quote }}
    imagePullPolicy: IfNotPresent
    securityContext:
      allowPrivilegeEscalation: false
      readOnlyRootFilesystem: true
      capabilities:
        drop: ["ALL"]
    env:
      {{- include "starling.env" . | nindent 6 }}
    volumeMounts:
      - name: config
        mountPath: /etc/iot
        readOnly: true
      - name: credentials
        mountPath: /var/run/secrets/iot
        readOnly: true
      {{- if eq .name "connector" }}
      - name: mqtt-tls
        mountPath: /var/run/secrets/mqtt
        readOnly: true
      - name: mqtt-policy
        mountPath: /etc/mqtt
        readOnly: true
      {{- end }}
    {{- if $migrating }}
    args: ["migrate", "up"]
    resources:
      {{- toYaml $v.migrationResources | nindent 6 }}
    {{- else }}
    args: ["serve"]
    ports:
      {{- $ports := include "starling.ports" .name | fromJsonArray -}}
      {{- if eq .name "connector" }}{{ $ports = concat $ports (include "starling.devicePorts" .root | fromJsonArray) }}{{ end }}
      {{- range $ports }}
      - {name: {{ .name }}, containerPort: {{ .port }}}
      {{- end }}
    startupProbe:
      httpGet: {path: /healthz, port: admin}
      periodSeconds: 5
      failureThreshold: 60
      timeoutSeconds: 3
    readinessProbe:
      httpGet: {path: /readyz, port: admin}
      periodSeconds: 5
      timeoutSeconds: 3
    livenessProbe:
      httpGet: {path: /healthz, port: admin}
      periodSeconds: 10
      timeoutSeconds: 3
    resources:
      {{- toYaml $resources | nindent 6 }}
    {{- end }}
volumes:
  - name: config
    configMap:
      name: {{ .id }}-config
      items:
        - {key: {{ $svc }}.yaml, path: {{ $svc }}.yaml}
  - name: credentials
    secret:
      secretName: {{ .id }}
      defaultMode: 0400
      items:
        {{- range include "starling.fields" . | fromJsonArray }}
        - {key: {{ . }}, path: {{ . }}}
        {{- end }}
  {{- if eq .name "connector" }}
  - name: mqtt-tls
    secret:
      secretName: {{ $v.connector.tlsSecretName | quote }}
      defaultMode: 0400
      items:
        - {key: tls.crt, path: tls.crt}
        - {key: tls.key, path: tls.key}
  - name: mqtt-policy
    configMap:
      name: {{ $v.connector.policyConfigMapName | quote }}
      items:
        - {key: ca.crt, path: ca.crt}
        - {key: blocklist.yaml, path: blocklist.yaml}
  {{- end }}
{{- end -}}
