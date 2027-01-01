{{/* 服务地址与网络策略都由调用关系导出。令牌受众、时限与重试仍由服务配置决定。 */}}
{{- define "starling.targets" -}}
{{- $v := .root.Values -}}
{{- $id := include "starling.instance" .root -}}
{{- $svc := include "starling.service" .name -}}
{{- $prefix := printf "IOT_%s_" (upper $svc) -}}
{{- range $dest := get (include "starling.calls" .root | fromJson) .name }}
{{- $target := printf "dns:///%s-%s:9000" $id $dest -}}
{{- if hasPrefix "script-" $dest }}
{{- $active := ternary $v.script.rulePools $v.script.pools (eq $.name "rule-eval") -}}
{{- if not (has (trimPrefix "script-" $dest) $active) }}{{ continue }}{{ end }}
{{- $pool := printf "%sSCRIPT__POOLS__%s__" $prefix (trimPrefix "script-" $dest | upper) }}
- name: {{ $pool }}TARGET
  value: {{ $target | quote }}
- name: {{ $pool }}TIMEOUT
  value: "2s"
- name: {{ $pool }}MAX_ATTEMPTS
  value: "1"
{{- else if eq $dest "iam-egress" }}
- name: IOT_IAM_EXTERNAL_IDENTITY__EGRESS_ADDR
  value: {{ $target | quote }}
- name: IOT_IAM_EXTERNAL_IDENTITY__KEY_ID
  value: {{ $v.keyIDs.iam | quote }}
{{- else if eq $svc "apigw" }}
- name: {{ $prefix }}BACKENDS__{{ include "starling.service" $dest | upper }}__TARGET
  value: {{ $target | quote }}
{{- else }}
- name: {{ $prefix }}{{ include "starling.service" $dest | upper }}__TARGET
  value: {{ $target | quote }}
{{- end }}
{{- end }}
{{- if eq $svc "apigw" }}
- name: IOT_APIGW_IAM_INTERNAL__TARGET
  value: "dns:///{{ $id }}-iam:9000"
{{- end }}
{{- if has $svc (list "apigw" "push") }}
- name: {{ $prefix }}JWKS__URL
  value: "http://{{ $id }}-iam:8080/.well-known/jwks.json"
{{- end }}
{{- if has $svc (list "command" "processor" "product") }}
{{- range $tenant, $name := $v.script.dedicated }}
- name: {{ $prefix }}SCRIPT__DEDICATED__{{ $tenant | upper }}
  value: {{ $name | quote }}
{{- end }}
{{- end }}
{{- if and (eq $svc "processor") $v.script.drainingPools }}
- name: IOT_PROCESSOR_SCRIPT__DRAINING_POOLS
  value: {{ join "," $v.script.drainingPools | quote }}
{{- end }}
{{- end -}}

{{- define "starling.env" -}}
{{- $v := .root.Values -}}
{{- $svc := include "starling.service" .name -}}
{{- $prefix := printf "IOT_%s_" (upper $svc) -}}
- name: {{ $prefix }}APP__ENV
  value: {{ $v.environment | quote }}
{{- range include "starling.fields" . | fromJsonArray }}
- name: {{ $prefix }}{{ . }}_FILE
  value: /var/run/secrets/iot/{{ . }}
{{- end }}
{{- if eq .role "serve" }}
{{- with include "starling.targets" . | trim }}
{{ . }}
{{- end }}
{{- with include "starling.p3Env" . | trim }}
{{ . }}
{{- end }}
{{- with get $v.goMemoryLimit (include "starling.resourceKey" .name) }}
- name: GOMEMLIMIT
  value: {{ . | quote }}
{{- end }}
{{- if eq $svc "iam" }}
- name: IOT_IAM_UNITS
  value: {{ ternary "egress" "api" (eq .name "iam-egress") | quote }}
{{- else if eq $svc "script" }}
- name: IOT_SCRIPT_POOL__NAME
  value: {{ trimPrefix "script-" .name | quote }}
{{- else if eq $svc "data" }}
{{- $writer := eq .name "data-writer" -}}
{{- $adapter := ternary $v.peers.tdengineWriter $v.peers.tdengineReader $writer -}}
{{- $endpoints := list -}}
{{- range $host := $adapter.hosts -}}
  {{- $endpoints = append $endpoints (printf "%s:%d" $host (int $adapter.port)) -}}
{{- end }}
- name: IOT_DATA_UNITS
  value: {{ trimPrefix "data-" .name | quote }}
- name: IOT_DATA_NATS__USER
  value: {{ .name | quote }}
- name: IOT_DATA_CACHE__USERNAME
  value: {{ .name | quote }}
- name: IOT_DATA_TDENGINE__USER
  value: {{ ternary "iot_writer" "iot_reader" $writer | quote }}
- name: IOT_DATA_TDENGINE__ENDPOINTS
  value: {{ join "," $endpoints | quote }}
{{- else if eq $svc "connector" }}
{{/* Pod UID 的长度固定，避免长 release 名派生的主机名超过节点名的 57 字符限制。 */}}
- name: IOT_CONNECTOR_NODE__NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.uid
- name: IOT_CONNECTOR_REGISTRY__WAIT_REPLICAS
  value: {{ $v.connector.waitReplicas | quote }}
- name: IOT_CONNECTOR_MQTT__TCP_ADDR
  value: {{ ternary ":1883" "" $v.connector.plaintextTCP | quote }}
- name: IOT_CONNECTOR_MQTT__WS_ADDR
  value: {{ ternary ":8083" "" $v.connector.plaintextWS | quote }}
- name: IOT_CONNECTOR_MQTT__TLS_ADDR
  value: ":8883"
- name: IOT_CONNECTOR_MQTT__WSS_ADDR
  value: ":8084"
- name: IOT_CONNECTOR_MQTT__TLS__CERT_PATH
  value: /var/run/secrets/mqtt/tls.crt
- name: IOT_CONNECTOR_MQTT__TLS__KEY_PATH
  value: /var/run/secrets/mqtt/tls.key
- name: IOT_CONNECTOR_MQTT__TLS__CLIENT_CA_PATH
  value: /etc/mqtt/ca.crt
- name: IOT_CONNECTOR_ADMISSION__BLOCKLIST_PATH
  value: /etc/mqtt/blocklist.yaml
{{- end }}
{{- end }}
{{- end -}}
