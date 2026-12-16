{{/* 名称需要为 -product-migrate-config 等后缀留出空间。 */}}
{{- define "starling.instance" -}}
{{- $id := default .Release.Name .Values.migrationAccessFor -}}
{{- if not (regexMatch "^[a-z]([-a-z0-9]*[a-z0-9])?$" $id) }}{{ fail "应用 release 名需以小写字母开头" }}{{ end -}}
{{- if gt (len $id) 40 }}{{ fail "应用 release 名不能超过 40 个字符" }}{{ end -}}
{{- $id -}}
{{- end -}}

{{- define "starling.selector" -}}
app.kubernetes.io/name: {{ .name | quote }}
app.kubernetes.io/instance: {{ include "starling.instance" .root | quote }}
app.kubernetes.io/component: {{ .role }}
{{- end -}}

{{- define "starling.labels" -}}
{{ include "starling.selector" . }}
app.kubernetes.io/part-of: starling
app.kubernetes.io/managed-by: {{ .root.Release.Service | quote }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | quote }}
{{- end -}}

{{- define "starling.image" -}}
{{- $img := .root.Values.image -}}
{{- $digest := get $img.digests .name -}}
{{- if $digest -}}
{{- printf "%s/%s@%s" $img.repository .name $digest -}}
{{- else -}}
{{- if eq .root.Values.environment "prod" }}{{ fail (printf "生产环境缺少 image.digests.%s" .name) }}{{ end -}}
{{- printf "%s/%s:%s" $img.repository .name $img.tag -}}
{{- end -}}
{{- end -}}

{{/* 远端存储按服务与作业隔离。只投影列出的属性，键名也用于配置映射与卷路径。 */}}
{{- define "starling.fields" -}}
{{- $kid := .root.Values.keyIDs -}}
{{- $keys := list "APP__DEV_SECRET_SHA256" -}}
{{- if eq .role "migrate" -}}
  {{- $keys = append $keys "MIGRATE__PASSWORD" -}}
{{- else -}}
  {{- $keys = append $keys "NATS__PASSWORD" -}}
  {{- if has .name (list "iam" "apigw") }}{{ $keys = append $keys "CACHE__PASSWORD" }}{{ end -}}
  {{- if eq .name "apigw" -}}
    {{- $keys = append $keys (printf "PRINCIPAL_TOKEN__KEYS__%s__PRIVATE_KEY" ($kid.apigw | upper)) -}}
  {{- else -}}
    {{- $keys = concat $keys (list "DB__PASSWORD" "KMS__TRANSIT__TOKEN" "PAGINATION__KEY") -}}
    {{- $issuers := dict "iam" (list "apigw" "product" "device" "pki" "data")
         "product" (list "apigw" "device" "data") "device" (list "apigw" "product" "pki" "data" "connector")
         "pki" (list "apigw" "connector") -}}
    {{- range get $issuers .name -}}
      {{- $keys = append $keys (printf "PRINCIPAL_TOKEN__KEYS__%s__PUBLIC_KEY" (get $kid . | upper)) -}}
    {{- end -}}
    {{- if eq .name "iam" -}}
      {{/* 分区维护器使用独立直连池，按 iam 设计 §8.2 保留迁移连接。 */}}
      {{- $keys = concat $keys (list "DB_DEK__PASSWORD" "MIGRATE__PASSWORD" "CAPTCHA__KEY" "PII__HMAC_KEY" "LOGIN__KEY_HASH_KEY") -}}
      {{- $extra := .root.Values.additionalKeyIDs | default dict -}}
      {{- range concat (list $kid.jwt) ($extra.jwt | default list) -}}
        {{- $keys = append $keys (printf "JWT__KEYS__%s__PRIVATE_KEY" (. | upper)) -}}
      {{- end -}}
      {{- range concat (list $kid.refresh) ($extra.refresh | default list) -}}
        {{- $keys = append $keys (printf "REFRESH__KEYS__%s__KEY" (. | upper)) -}}
      {{- end -}}
    {{- else -}}
      {{- $keys = append $keys (printf "SERVICE_TOKEN__KEYS__%s__PRIVATE_KEY" (get $kid .name | upper)) -}}
      {{- if has .name (list "pki" "device") }}{{ $keys = append $keys "DB_PLATFORM__PASSWORD" }}{{ end -}}
      {{- if eq .name "device" }}{{ $keys = append $keys "OSS__SECRET_KEY" }}{{ end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- $keys | toJson -}}
{{- end -}}
