{{/* 名称需要为 -product-migrate-config 等后缀留出空间。 */}}
{{- define "starling.instance" -}}
{{- $id := coalesce .Values.readerAccessFor .Values.writerAccessFor .Values.migrationAccessFor .Release.Name -}}
{{- if not (regexMatch "^[a-z]([-a-z0-9]*[a-z0-9])?$" $id) }}{{ fail "应用 release 名需以小写字母开头" }}{{ end -}}
{{- if gt (len $id) 40 }}{{ fail "应用 release 名不能超过 40 个字符" }}{{ end -}}
{{- $id -}}
{{- end -}}

{{- define "starling.selector" -}}
app.kubernetes.io/name: {{ .name | quote }}
app.kubernetes.io/instance: {{ include "starling.instance" .root | quote }}
app.kubernetes.io/component: {{ .role }}
{{- end -}}

{{/* 升级不能修改已有 Deployment 的 selector。将环境标签限定在 Pod 与网络策略。 */}}
{{- define "starling.podSelector" -}}
{{ include "starling.selector" . }}
starling.io/environment: {{ .root.Values.environment | quote }}
{{- end -}}

{{/* TD-54 仅临时允许本次为 TDengine 初始化账号的 iotctl Job。 */}}
{{- define "starling.jobSelector" -}}
starling.io/environment: {{ .Values.environment | quote }}
app.kubernetes.io/name: iotctl
app.kubernetes.io/instance: {{ include "starling.instance" . | quote }}
batch.kubernetes.io/job-name: {{ .Values.writerJobName | quote }}
{{- end -}}

{{- define "starling.labels" -}}
{{ include "starling.selector" . }}
app.kubernetes.io/part-of: starling
app.kubernetes.io/managed-by: {{ .root.Release.Service | quote }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | quote }}
{{- end -}}

{{- define "starling.image" -}}
{{- $img := .root.Values.image -}}
{{- $svc := include "starling.service" .name -}}
{{- $digest := get $img.digests $svc -}}
{{- if and (eq .root.Values.environment "prod") (not $digest) }}{{ fail (printf "生产环境缺少 image.digests.%s" $svc) }}{{ end -}}
{{/* writer 先于 api 滚动。迁移钩子也用新 writer 镜像，先执行兼容旧 api 的扩展。 */}}
{{- $candidate := ternary "data-writer" .name (and (eq .role "migrate") (eq $svc "data")) -}}
{{- if eq .role "migrate" -}}
  {{- if eq $svc "rule" }}{{ $candidate = "rule-eval" }}{{ end -}}
  {{- if eq $svc "notify" }}{{ $candidate = "notify-api" }}{{ end -}}
{{- end -}}
{{- $digest = get $img.canary $candidate | default $digest -}}
{{- if $digest -}}
{{- printf "%s/%s@%s" $img.repository $svc $digest -}}
{{- else -}}
{{- printf "%s/%s:%s" $img.repository $svc $img.tag -}}
{{- end -}}
{{- end -}}

{{/* 远端存储按工作负载与作业隔离。只投影列出的属性，键名也用于配置映射与卷路径。 */}}
{{- define "starling.fields" -}}
{{- $kid := .root.Values.keyIDs -}}
{{- $svc := include "starling.service" .name -}}
{{- $keys := list "APP__DEV_SECRET_SHA256" -}}
{{- if eq .role "migrate" -}}
  {{- $keys = append $keys "MIGRATE__PASSWORD" -}}
{{- else if eq .name "iam-egress" -}}
  {{- $extra := .root.Values.additionalKeyIDs | default dict -}}
  {{- range concat (list $kid.iam) (get ($extra.issuers | default dict) "iam" | default list) -}}
    {{- $keys = append $keys (printf "PRINCIPAL_TOKEN__KEYS__%s__PUBLIC_KEY" (upper .)) -}}
  {{- end -}}
{{- else -}}
  {{- if eq $svc "connector" -}}
    {{- $keys = append $keys "NATS_SIGNING__SEED" -}}
  {{- else if and (ne $svc "script") (not (has .name (list "processor" "notify-egress"))) -}}
    {{- $keys = append $keys "NATS__PASSWORD" -}}
  {{- end -}}
  {{- if or (has $svc (list "iam" "apigw" "connector" "processor" "scheduler" "data" "command" "device")) (eq .name "rule-eval") -}}
    {{- $keys = append $keys "CACHE__PASSWORD" -}}
  {{- end -}}
  {{- if and (has $svc (include "starling.migrations" .root | fromJsonArray)) (ne .name "notify-egress") }}{{ $keys = append $keys "DB__PASSWORD" }}{{ end -}}
  {{- if has .name (list "pki" "device" "scheduler" "command" "data-api") }}{{ $keys = append $keys "DB_PLATFORM__PASSWORD" }}{{ end -}}
  {{- if has .name (list "iam" "product" "device" "pki" "scheduler" "command" "rule-eval" "alarm" "notify-api" "data-writer" "ota") -}}
    {{- $keys = append $keys "PURGE__DB__PASSWORD" -}}
  {{- end -}}
  {{- if has .name (list "iam" "product" "device" "pki") }}{{ $keys = append $keys "KMS__TRANSIT__TOKEN" }}{{ end -}}
  {{- if has .name (list "iam" "product" "device" "pki" "command" "data-api") }}{{ $keys = append $keys "PAGINATION__KEY" }}{{ end -}}
  {{/* 仅有 iam、command 的常驻进程需要直连主库维护分区。 */}}
  {{- if has .name (list "iam" "command") }}{{ $keys = append $keys "MIGRATE__PASSWORD" }}{{ end -}}
  {{- if eq $svc "data" }}{{ $keys = append $keys "TDENGINE__PASSWORD" }}{{ end -}}
  {{- if has .name (list "device" "alarm" "data-api" "data-writer") }}{{ $keys = append $keys "OSS__SECRET_KEY" }}{{ end -}}
  {{- if eq .name "scheduler" }}{{ $keys = append $keys "PAGINATION__KEY" }}{{ end -}}
  {{- if has .name (list "rule-eval" "alarm" "notify-api") -}}
    {{- $keys = concat $keys (list "DB_PLATFORM__PASSWORD" "DEK_DB__PASSWORD" "PAGINATION__KEY" "KMS__TRANSIT__TOKEN") -}}
  {{- end -}}
  {{- if eq .name "notify-api" }}{{ $keys = append $keys "PII_HMAC_KEY" }}{{ end -}}
  {{- $extra := .root.Values.additionalKeyIDs | default dict -}}
  {{- range include "starling.issuers" . | fromJsonArray -}}
    {{- range concat (list (get $kid .)) (get ($extra.issuers | default dict) . | default list) -}}
      {{- $keys = append $keys (printf "PRINCIPAL_TOKEN__KEYS__%s__PUBLIC_KEY" (upper .)) -}}
    {{- end -}}
  {{- end -}}
  {{- if eq $svc "apigw" -}}
    {{- $keys = append $keys (printf "PRINCIPAL_TOKEN__KEYS__%s__PRIVATE_KEY" ($kid.apigw | upper)) -}}
  {{- else if eq $svc "iam" -}}
    {{- $keys = concat $keys (list "EXTERNAL_IDENTITY__PRINCIPAL_KEY" "OSS__SECRET_KEY") -}}
    {{- $keys = concat $keys (list "DB_DEK__PASSWORD" "CAPTCHA__KEY" "PII__HMAC_KEY" "LOGIN__KEY_HASH_KEY") -}}
    {{- range concat (list $kid.jwt) ($extra.jwt | default list) -}}
      {{- $keys = append $keys (printf "JWT__KEYS__%s__PRIVATE_KEY" (. | upper)) -}}
    {{- end -}}
    {{- range concat (list $kid.refresh) ($extra.refresh | default list) -}}
      {{- $keys = append $keys (printf "REFRESH__KEYS__%s__KEY" (. | upper)) -}}
    {{- end -}}
  {{- else if ne $svc "scheduler" -}}
    {{- $keys = append $keys (printf "SERVICE_TOKEN__KEYS__%s__PRIVATE_KEY" (get $kid (include "starling.issuer" .) | upper)) -}}
  {{- end -}}
{{- end -}}
{{- $keys | toJson -}}
{{- end -}}

{{/* 字段在远端与 Secret 中的名称。IAM 出站私钥的配置项不含 kid，由名称携带，切换签发方时不会用新 kid 搭配旧私钥启动。 */}}
{{- define "starling.property" -}}
{{- if eq .field "EXTERNAL_IDENTITY__PRINCIPAL_KEY" -}}
{{- printf "%s__%s" .field (upper .root.Values.keyIDs.iam) -}}
{{- else -}}
{{- .field -}}
{{- end -}}
{{- end -}}
