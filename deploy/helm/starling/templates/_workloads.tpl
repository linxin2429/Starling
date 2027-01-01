{{/* 资源按工作负载命名。镜像与配置文件名取服务名，签名身份按调用角色独立解析。 */}}
{{- define "starling.service" -}}
{{- if has . (list "data-api" "data-writer") -}}data
{{- else if hasPrefix "script-" . -}}script
{{- else if or (eq . "rule-eval") (hasPrefix "rule-sink-" .) -}}rule
{{- else if hasPrefix "notify-" . -}}notify
{{- else if eq . "iam-egress" -}}iam
{{- else -}}{{ . }}
{{- end -}}
{{- end -}}

{{/* keyIDs 的索引不能只取逻辑服务。转发与外发各自持有专用身份，
     规则脚本的 sub 仍为 script，但其 kid 与原脚本池完全隔离。 */}}
{{- define "starling.issuer" -}}
{{- if or (hasPrefix "rule-sink-" .name) (eq .name "notify-egress")
      (and (hasPrefix "script-" .name) (has (trimPrefix "script-" .name) .root.Values.script.rulePools)) -}}
  {{- .name -}}
{{- else -}}
  {{- include "starling.service" .name -}}
{{- end -}}
{{- end -}}

{{- define "starling.migrations" -}}
{{- list "iam" "product" "device" "pki" "scheduler" "command" "data" "rule" "alarm" "notify" | toJson -}}
{{- end -}}

{{/* 每条边表示 gRPC 调用，同时生成入站、出站与被调用方的验签公钥。
     data 两个单元与 script 各池使用独立网络身份，公钥按签发者去重。 */}}
{{- define "starling.calls" -}}
{{- $pools := list -}}
{{/* 变更拓扑时先部署新池、最后移除旧池，给各调用方的滚动升级保留访问窗口。 */}}
{{- range concat .Values.script.pools .Values.script.standbyPools .Values.script.drainingPools -}}
  {{- $pools = append $pools (printf "script-%s" .) -}}
{{- end -}}
{{- $rules := list -}}
{{- range .Values.script.rulePools }}{{ $rules = append $rules (printf "script-%s" .) }}{{ end -}}
{{- $calls := dict
  "iam"         (list "iam-egress")
  "iam-egress"  (list)
  "apigw"       (list "iam" "product" "device" "pki" "connector" "processor" "data-api" "command" "rule-eval" "alarm" "notify-api")
  "device"      (list "iam" "product")
  "product"     (concat (list "iam" "device") $pools)
  "pki"         (list "iam" "device")
  "connector"   (list "iam" "product" "device" "pki")
  "scheduler"   (list)
  "processor"   (concat (list "product" "scheduler") $pools)
  "command"     (concat (list "iam" "device" "product" "scheduler" "rule-eval") $pools)
  "data-writer" (list "iam" "product")
  "data-api"    (list "iam" "product" "device" "scheduler")
  "rule-eval"   (concat (list "iam" "device" "product" "command" "alarm" "notify-api" "data-api" "scheduler") $rules)
  "alarm"       (list "iam" "product" "device" "rule-eval" "notify-api" "scheduler")
  "notify-api"  (list "iam" "alarm" "rule-eval")
  "notify-egress" (list "notify-api")
  "push"        (list "iam" "device") -}}
{{- range $pools }}{{ $_ := set $calls . (list "product") }}{{ end -}}
{{- range $rules }}{{ $_ := set $calls . (list "rule-eval") }}{{ end -}}
{{- range $group, $_ := .Values.sink.groups -}}
  {{- $_ := set $calls (printf "rule-sink-%s" $group) (list "rule-eval") -}}
{{- end -}}
{{- $calls | toJson -}}
{{- end -}}

{{- define "starling.issuers" -}}
{{- $issuers := list -}}
{{/* 先登记验签方，不提前授予新调用方网络访问和内部权限。 */}}
{{- if eq .name "iam" }}{{ $issuers = list "processor" "ota" "scheduler" }}{{ end -}}
{{- range $caller, $targets := include "starling.calls" .root | fromJson -}}
  {{- if has $.name $targets -}}
    {{- $issuers = append $issuers (include "starling.issuer" (dict "root" $.root "name" $caller)) -}}
  {{- end -}}
{{- end -}}
{{- $issuers | uniq | toJson -}}
{{- end -}}

{{/* 首装先建立 EVENTS 消费者、调度分片与接入依赖，不给尚未部署的调用方放行。
     验签公钥仍须与完整的外置服务白名单匹配，故 starling.issuers 始终取完整调用图。 */}}
{{- define "starling.activeCalls" -}}
{{- $calls := include "starling.calls" . | fromJson -}}
{{- if .Values.writerBootstrap -}}
  {{- $startup := pick $calls "data-writer" "scheduler" "iam" "iam-egress" "product" "device" "pki" -}}
  {{- range $name, $targets := $calls -}}
    {{- if and (hasPrefix "script-" $name) (not (has (trimPrefix "script-" $name) $.Values.script.rulePools)) -}}
      {{- $_ := set $startup $name $targets -}}
    {{- end -}}
  {{- end -}}
  {{- $calls = $startup -}}
{{- end -}}
{{- $calls | toJson -}}
{{- end -}}

{{/* 供访问层生成与迁移 Job 同名的资源，常驻服务只遍历已部署的调用图。 */}}
{{- define "starling.names" -}}
{{- if .Values.migrationAccessFor -}}
  {{- include "starling.migrations" . -}}
{{- else -}}
  {{- keys (include "starling.activeCalls" . | fromJson) | sortAlpha | toJson -}}
{{- end -}}
{{- end -}}

{{- define "starling.ports" -}}
{{- $ports := list -}}
{{- if not (or (has . (list "apigw" "push" "data-writer" "notify-egress")) (hasPrefix "rule-sink-" .)) -}}
  {{- $ports = append $ports (dict "name" "grpc" "port" 9000) -}}
{{- end -}}
{{- if has . (list "iam" "apigw" "push" "rule-eval") -}}
  {{- $ports = append $ports (dict "name" "http" "port" 8080) -}}
{{- end -}}
{{- append $ports (dict "name" "admin" "port" 9090) | toJson -}}
{{- end -}}

{{- define "starling.devicePorts" -}}
{{- $ports := list (dict "name" "mqtt-tls" "port" 8883) (dict "name" "mqtt-wss" "port" 8084) -}}
{{- if .Values.connector.plaintextTCP }}{{ $ports = append $ports (dict "name" "mqtt" "port" 1883) }}{{ end -}}
{{- if .Values.connector.plaintextWS }}{{ $ports = append $ports (dict "name" "mqtt-ws" "port" 8083) }}{{ end -}}
{{- $ports | toJson -}}
{{- end -}}

{{- define "starling.resourceKey" -}}
{{- if hasPrefix "script-" . -}}script
{{- else if hasPrefix "rule-sink-" . -}}rule-sink
{{- else -}}{{ . }}
{{- end -}}
{{- end -}}
