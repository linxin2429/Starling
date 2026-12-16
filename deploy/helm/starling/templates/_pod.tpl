{{/* 同一镜像分别调用 serve 和 migrate up，配置与 Secret 按作业隔离。 */}}
{{- define "starling.pod" -}}
{{- $migrating := eq .role "migrate" -}}
{{- $v := .root.Values -}}
{{- $ctx := . -}}
automountServiceAccountToken: false
enableServiceLinks: false
terminationGracePeriodSeconds: 60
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
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        {{- include "starling.selector" . | nindent 8 }}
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
      - name: IOT_{{ .name | upper }}_APP__ENV
        value: {{ $v.environment | quote }}
      {{- range include "starling.fields" . | fromJsonArray }}
      - name: IOT_{{ $ctx.name | upper }}_{{ . }}_FILE
        value: /var/run/secrets/iot/{{ . }}
      {{- end }}
    volumeMounts:
      - name: config
        mountPath: /etc/iot
        readOnly: true
      - name: credentials
        mountPath: /var/run/secrets/iot
        readOnly: true
    {{- if $migrating }}
    args: ["migrate", "up"]
    resources:
      {{- toYaml $v.migrationResources | nindent 6 }}
    {{- else }}
    args: ["serve"]
    ports:
      {{- if ne .name "apigw" }}
      - {name: grpc, containerPort: 9000}
      {{- end }}
      {{- if has .name (list "iam" "apigw") }}
      - {name: http, containerPort: 8080}
      {{- end }}
      - {name: admin, containerPort: 9090}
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
      {{- toYaml $v.resources | nindent 6 }}
    {{- end }}
volumes:
  - name: config
    configMap:
      name: {{ .id }}-config
      items:
        - {key: {{ .name }}.yaml, path: {{ .name }}.yaml}
  - name: credentials
    secret:
      secretName: {{ .id }}
      defaultMode: 0400
      items:
        {{- range include "starling.fields" . | fromJsonArray }}
        - {key: {{ . }}, path: {{ . }}}
        {{- end }}
{{- end -}}
