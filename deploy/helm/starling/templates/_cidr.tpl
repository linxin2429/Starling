{{/* 将网络地址编码为带地址族的二进制前缀，避免 IPv4 非整字节掩码、
     IPv6 压缩及较宽授权网段包住禁址。只接受网络地址，拒绝通配和嵌入地址。 */}}
{{- define "starling.cidr" -}}
{{- $fields := splitList "/" . -}}
{{- $ip := first $fields -}}
{{- $size := int (last $fields) -}}
{{- $bits := "" -}}
{{- $error := printf "无效的 CIDR %s" . -}}
{{- if contains ":" $ip -}}
  {{- $sides := splitList "::" $ip -}}
  {{- $words := list -}}
  {{- if eq (len $sides) 2 -}}
    {{- $left := list -}}
    {{- $right := list -}}
    {{- if first $sides }}{{ $left = splitList ":" (first $sides) }}{{ end -}}
    {{- if last $sides }}{{ $right = splitList ":" (last $sides) }}{{ end -}}
    {{- $zeros := int (sub 8 (add (len $left) (len $right))) -}}
    {{- if le $zeros 0 }}{{ fail $error }}{{ end -}}
    {{- $words = $left -}}
    {{- range until $zeros }}{{ $words = append $words "0" }}{{ end -}}
    {{- $words = concat $words $right -}}
  {{- else -}}
    {{- $words = splitList ":" $ip -}}
  {{- end -}}
  {{- if ne (len $words) 8 }}{{ fail $error }}{{ end -}}
  {{- $digits := dict -}}
  {{- range until 16 }}{{ $_ := set $digits (printf "%x" .) (printf "%04b" .) }}{{ end -}}
  {{- range $words -}}
    {{- if not (regexMatch "^[a-f0-9]{1,4}$" .) }}{{ fail $error }}{{ end -}}
    {{- range splitList "" (printf "%04s" .) -}}
      {{- $bits = print $bits (get $digits .) -}}
    {{- end -}}
  {{- end -}}
{{- else -}}
  {{- $octets := splitList "." $ip -}}
  {{- if ne (len $octets) 4 }}{{ fail $error }}{{ end -}}
  {{- range $octets -}}
    {{- if or (not (regexMatch "^(0|[1-9][0-9]{0,2})$" .)) (gt (int .) 255) }}{{ fail $error }}{{ end -}}
    {{- $bits = print $bits (printf "%08b" (int .)) -}}
  {{- end -}}
{{- end -}}
{{- if or (le $size 0) (gt $size (len $bits)) (contains "1" (substr $size -1 $bits)) }}{{ fail $error }}{{ end -}}
{{- printf "v%d-%s" (len $bits) (substr 0 $size $bits) -}}
{{- end -}}

{{- define "starling.validateEgress" -}}
{{- $egress := .Values.egress -}}
{{- $blocked := list -}}
{{- range concat .Values.ingress.trustedProxies $egress.platformCIDRs -}}
  {{- $blocked = append $blocked (include "starling.cidr" .) -}}
{{- end -}}
{{- if $egress.destinations -}}
  {{- if not $egress.platformCIDRs }}{{ fail "启用外发前必须列明平台及集群禁止访问的网段" }}{{ end -}}
  {{/* 与 pkg/egress 默认禁止的 IPv4 和全球单播 IPv6 特殊地址保持一致。 */}}
  {{- $private := list "10.0.0.0/8" "172.16.0.0/12" "192.168.0.0/16" -}}
  {{- $iamBlocked := $blocked -}}
  {{- range list "0.0.0.0/8" "10.0.0.0/8" "100.64.0.0/10" "127.0.0.0/8" "169.254.0.0/16"
        "172.16.0.0/12" "192.0.0.0/24" "192.0.2.0/24" "192.88.99.0/24" "192.168.0.0/16"
        "198.18.0.0/15" "198.51.100.0/24" "203.0.113.0/24" "224.0.0.0/4" "240.0.0.0/4"
        "168.63.129.16/32" "2001::/23" "2001:db8::/32" "2002::/16" "3fff::/20" -}}
    {{- $blocked = append $blocked (include "starling.cidr" .) -}}
    {{- if not (has . $private) }}{{ $iamBlocked = append $iamBlocked (include "starling.cidr" .) }}{{ end -}}
  {{- end -}}
  {{- $calls := include "starling.calls" . | fromJson -}}
  {{- range $name, $pairs := $egress.destinations -}}
    {{- if not (hasKey $calls $name) }}{{ fail "外发策略必须指向已登记的工作负载" }}{{ end -}}
    {{- $ports := ternary (list 443 465) (list 443 9093 5671 8883 4222 6380 5432 3306) (eq $name "notify-egress") -}}
    {{- $deny := $blocked -}}
    {{- if eq $name "iam-egress" -}}
      {{- $ports = list 443 636 389 -}}
      {{- $deny = $iamBlocked -}}
    {{- end -}}
    {{- range $pair := $pairs -}}
      {{- if not (has (int $pair.port) $ports) }}{{ fail (printf "%s 不支持该外发端口" $name) }}{{ end -}}
      {{- $target := include "starling.cidr" $pair.cidr -}}
      {{- if and (hasPrefix "v128-" $target) (not (hasPrefix "v128-001" $target)) (not (and (eq $name "iam-egress") (hasPrefix "v128-1111110" $target))) }}{{ fail "IPv6 目标必须是全球单播地址或获准的私网目录" }}{{ end -}}
      {{- range $deny -}}
        {{- if or (hasPrefix . $target) (hasPrefix $target .) }}{{ fail (printf "%s 的公网目标与禁止网段相交" $name) }}{{ end -}}
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}
