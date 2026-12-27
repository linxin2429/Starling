{{/* 资源按工作负载命名。共享镜像、配置文件名与签名身份取服务名。 */}}
{{- define "starling.service" -}}
{{- if has . (list "data-api" "data-writer") -}}data
{{- else if hasPrefix "script-" . -}}script
{{- else -}}{{ . }}
{{- end -}}
{{- end -}}

{{- define "starling.migrations" -}}
{{- list "iam" "product" "device" "pki" "scheduler" "command" "data" | toJson -}}
{{- end -}}

{{/* 每条边表示 gRPC 调用，同时生成入站、出站与被调用方的验签公钥。
     data 两个单元与 script 各池使用独立网络身份，公钥按服务去重。 */}}
{{- define "starling.calls" -}}
{{- $pools := list -}}
{{/* 变更拓扑时先部署新池、最后移除旧池，给各调用方的滚动升级保留访问窗口。 */}}
{{- range concat .Values.script.pools .Values.script.standbyPools .Values.script.drainingPools -}}
  {{- $pools = append $pools (printf "script-%s" .) -}}
{{- end -}}
{{- $calls := dict
  "iam"         (list)
  "apigw"       (list "iam" "product" "device" "pki" "connector" "processor" "data-api" "command")
  "device"      (list "iam" "product")
  "product"     (concat (list "iam" "device") $pools)
  "pki"         (list "iam" "device")
  "connector"   (list "iam" "product" "device" "pki")
  "scheduler"   (list)
  "processor"   (concat (list "product" "scheduler") $pools)
  "command"     (concat (list "iam" "device" "product" "scheduler") $pools)
  "data-writer" (list "iam" "product")
  "data-api"    (list "iam" "product" "device")
  "push"        (list "iam" "device") -}}
{{- range $pools }}{{ $_ := set $calls . (list "product") }}{{ end -}}
{{- $calls | toJson -}}
{{- end -}}

{{- define "starling.issuers" -}}
{{- $issuers := list -}}
{{- range $caller, $targets := include "starling.calls" .root | fromJson -}}
  {{- if has $.name $targets -}}
    {{- $issuers = append $issuers (include "starling.service" $caller) -}}
  {{- end -}}
{{- end -}}
{{- $issuers | uniq | toJson -}}
{{- end -}}

{{/* 首装先建立 EVENTS 消费者、调度分片与接入依赖，不给尚未部署的调用方放行。
     验签公钥仍须与完整的外置服务白名单匹配，故 starling.issuers 始终取完整调用图。 */}}
{{- define "starling.activeCalls" -}}
{{- $calls := include "starling.calls" . | fromJson -}}
{{- if .Values.writerBootstrap -}}
  {{- $startup := pick $calls "data-writer" "scheduler" "iam" "product" "device" "pki" -}}
  {{- range $name, $targets := $calls -}}
    {{- if hasPrefix "script-" $name }}{{ $_ := set $startup $name $targets }}{{ end -}}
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
{{- if not (has . (list "apigw" "push" "data-writer")) -}}
  {{- $ports = append $ports (dict "name" "grpc" "port" 9000) -}}
{{- end -}}
{{- if has . (list "iam" "apigw" "push") -}}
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
{{- else -}}{{ . }}
{{- end -}}
{{- end -}}
