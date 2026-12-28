{{/* TD-54 的入站许可由 taosAdapter 所在命名空间单独发布。
     服务的 namespaceSelector 和 podSelector 必须在同一个 from 条目内。 */}}
{{- define "starling.adapterAccess" -}}
{{- $writer := eq .unit "writer" -}}
{{- $v := .root.Values -}}
{{- $adapter := ternary $v.peers.tdengineWriter $v.peers.tdengineReader $writer -}}
{{- $namespace := ternary $v.writerClientNamespace $v.readerClientNamespace $writer -}}
{{- $name := ternary "data-writer" "data-api" $writer -}}
{{- $ctx := dict "root" .root "name" $name "role" "serve" -}}
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "starling.instance" .root }}-tdengine-{{ .unit }}
  labels:
    {{- include "starling.labels" $ctx | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: {{ $adapter.name | quote }}
  policyTypes: [Ingress]
  ingress:
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: {{ $namespace | quote }}
          podSelector:
            matchLabels:
              {{- include "starling.podSelector" $ctx | nindent 14 }}
        {{- if and $writer $v.writerJobName }}
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: {{ $namespace | quote }}
          podSelector:
            matchLabels:
              {{- include "starling.jobSelector" .root | nindent 14 }}
        {{- end }}
      ports: [{port: {{ $adapter.port }}, protocol: TCP}]
{{- end -}}
