{{/* 启动时逐组核对外置 ConfigMap 的路由、所属租户与服务角色。 */}}
{{- define "starling.sinkBindings" -}}
{{- $bindings := list -}}
{{- range $group, $policy := .root.Values.sink.groups -}}
  {{- if or (eq $.name "rule-eval") (eq $.name (printf "rule-sink-%s" $group)) -}}
    {{- $bindings = append $bindings (printf "%s=%s" $group (join "," $policy.tenants)) -}}
  {{- end -}}
{{- end -}}
{{- join ";" $bindings -}}
{{- end -}}

{{- define "starling.p3Env" -}}
{{- $v := .root.Values -}}
{{- $svc := include "starling.service" .name -}}
{{- $prefix := printf "IOT_%s_" (upper $svc) -}}
{{- $issuer := include "starling.issuer" . -}}
{{- if has $svc (list "rule" "alarm" "notify" "command" "data") }}
- name: {{ $prefix }}ROLLOUT__INTERNAL
  value: {{ join "," $v.rollout.internal | quote }}
- name: {{ $prefix }}ROLLOUT__EXTERNAL
  value: {{ join "," $v.rollout.external | quote }}
{{- end }}
{{- if or (has $svc (list "rule" "alarm" "notify")) (and (eq $svc "script") (ne $issuer "script")) }}
- name: {{ $prefix }}SERVICE_TOKEN__ACTIVE
  value: {{ get $v.keyIDs $issuer | quote }}
{{- end }}
{{- if and (has $svc (list "rule" "alarm" "notify")) (ne .name "notify-egress") }}
- name: {{ $prefix }}NATS__USER
  value: {{ .name | quote }}
{{- end }}
{{- if has $svc (list "rule" "notify") }}
- name: {{ $prefix }}UNITS
  value: {{ if eq $svc "rule" }}{{ ternary "eval" "sink" (eq .name "rule-eval") }}{{ else }}{{ trimPrefix "notify-" .name }}{{ end }}
{{- end }}
{{- if eq $svc "rule" }}
- name: IOT_RULE_SINK__SLOTS
  value: {{ $v.sink.slotsPerGroup | int | quote }}
- name: IOT_RULE_SINK__BINDINGS
  value: {{ include "starling.sinkBindings" . | quote }}
{{- if hasPrefix "rule-sink-" .name }}
- name: IOT_RULE_SINK__GROUP
  value: {{ trimPrefix "rule-sink-" .name | quote }}
{{- else }}
- name: IOT_RULE_CACHE__USERNAME
  value: "rule"
- name: IOT_RULE_SCRIPT__DRAFT_TIMEOUT
  value: "5s"
- name: IOT_RULE_WORKFLOW__ARCHIVE_RPC_PER_SECOND
  value: {{ $v.archive.rpcPerSecond | int | quote }}
- name: IOT_RULE_WORKFLOW__ARCHIVE_RESERVED_BYTES
  value: {{ $v.archive.reservedBytes | int64 | quote }}
- name: IOT_RULE_SUBSCRIPTION__WS_ADDR
  value: ":8080"
- name: IOT_RULE_SUBSCRIPTION__TENANTS
  value: {{ join "," $v.subscriptions.tenants | quote }}
- name: IOT_RULE_SUBSCRIPTION__STREAM_EPOCH
  value: {{ $v.subscriptions.streamEpoch | quote }}
- name: IOT_RULE_SUBSCRIPTION__MAX_ENTRIES
  value: {{ $v.subscriptions.maxEntries | int | quote }}
- name: IOT_RULE_SUBSCRIPTION__BYTES_PER_SECOND
  value: {{ $v.subscriptions.bytesPerSecond | int | quote }}
{{- end }}
{{- end }}
{{- if and $v.egress.platformCIDRs (or (hasPrefix "rule-sink-" .name) (eq .name "notify-egress")) }}
- name: {{ $prefix }}{{ ternary "SINK" "EGRESS" (eq $svc "rule") }}__DENY_CIDRS
  value: {{ join "," $v.egress.platformCIDRs | quote }}
{{- end }}
{{- if and $v.ingress.trustedProxies (has .name (list "apigw" "push" "rule-eval")) }}
{{- $edge := get (dict "apigw" "GATEWAY" "push" "HTTP_EDGE" "rule-eval" "SUBSCRIPTION") .name }}
- name: {{ $prefix }}{{ $edge }}__TRUSTED_PROXIES
  value: {{ join "," $v.ingress.trustedProxies | quote }}
{{- end }}
{{- if has .name (list "connector" "processor" "data-api" "data-writer" "rule-eval") }}
- name: {{ $prefix }}TELEMETRY__ENABLED
  value: {{ $v.telemetryLog.enabled | quote }}
{{- end }}
{{- if eq .name "rule-eval" }}
- name: IOT_RULE_TELEMETRY__SOURCE_EPOCH_FILE
  value: /var/lib/starling/ingest/source_epoch
{{- end }}
{{- if eq $svc "data" }}
- name: IOT_DATA_WRITER__INGEST__SCRIPT_POOLS
  value: {{ join "," (concat $v.script.pools $v.script.drainingPools | sortAlpha) | quote }}
{{- end }}
{{- if has .name (list "processor" "data-writer") }}
{{- $ingest := ternary "IOT_PROCESSOR_INGEST__" "IOT_DATA_WRITER__INGEST__" (eq .name "processor") }}
- name: {{ $ingest }}SOURCE_EPOCH_FILE
  value: /var/lib/starling/ingest/source_epoch
- name: {{ $ingest }}BLOCK_SIZE
  value: {{ $v.ingest.blockSize | int | quote }}
- name: {{ $ingest }}REPLICAS
  value: "3"
- name: {{ $ingest }}BASELINE_PATH
  value: /var/lib/starling/ingest/baseline.json
{{- if eq .name "processor" }}
- name: IOT_PROCESSOR_INGEST__VERIFY_SLOT
  valueFrom:
    fieldRef:
      fieldPath: metadata.labels['apps.kubernetes.io/pod-index']
- name: IOT_PROCESSOR_NATS__USER
  value: processor-$(IOT_PROCESSOR_INGEST__VERIFY_SLOT)
- name: IOT_PROCESSOR_NATS__PASSWORD_FILE
  value: /var/run/secrets/processor-slot/nats
{{- else }}
- name: IOT_DATA_WRITER__INGEST__PLAN_MAINTAINER_NATS__USER
  value: "ingest-plan-maintainer"
- name: IOT_DATA_WRITER__INGEST__PLAN_MAINTAINER_NATS__PASSWORD_FILE
  value: /var/run/secrets/maintenance/NATS__PASSWORD
{{- end }}
{{- end }}
{{- if has .name (list "rule-eval" "data-writer") }}
- name: {{ $prefix }}LATEST__PROOF_EPOCH_FILE
  value: /var/lib/starling/ingest/proof_epoch
{{- end }}
{{- /* data 两个单元复用同一配置文件，只有 API 执行有界的导出步骤。 */}}
{{- $timeout := "" -}}
{{- if has .name (list "alarm" "data-api") -}}
  {{- $timeout = "120s" -}}
{{- else if or (eq .name "data-writer") (eq $svc "rule") (and (eq $svc "script") (ne $issuer "script")) -}}
  {{- $timeout = "45s" -}}
{{- else if eq $svc "notify" -}}
  {{- $timeout = "30s" }}
- name: {{ $prefix }}APP__SHUTDOWN__DRAIN_DELAY
  value: "5s"
{{- end }}
{{- if $timeout }}
- name: {{ $prefix }}APP__SHUTDOWN__TIMEOUT
  value: {{ $timeout | quote }}
{{- end }}
{{- if has .name (list "iam" "device" "alarm" "data-api" "data-writer") }}
- name: {{ $prefix }}OSS__ACCESS_KEY
  value: {{ get $v.objectIdentities .name | quote }}
{{- end }}
{{- end -}}
