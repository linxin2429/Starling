#!/usr/bin/env bash
# 从最终渲染的 Compose JSON 仅提取端口。不能将展开后的凭据或环境变量记入日志。
set -euo pipefail
jq -er '
  .services | to_entries[] | .key as $name | .value
  | ( .ports[]? | [$name, (.protocol // "tcp"), (.host_ip // "0.0.0.0"), (.published // "")] ),
    ( select(.network_mode == "host") | .environment | to_entries[]
      | select((.key | test("^IOT_CONNECTOR_(MQTT__(TCP|TLS|WS|WSS)_ADDR|(GRPC|APP__ADMIN)__ADDR)$")) and .value != "")
      | .value | split(":") | [$name, "tcp", .[0], .[1]] )
  | @tsv
' | awk -F '\t' '
  NF != 4 || $2 !~ /^(tcp|udp)$/ || $4 !~ /^[1-9][0-9]*$/ || $4>65535 {
    print "编排存在缺失或不可验证的宿主端口" >"/dev/stderr"; failed=1; next
  }
  $1 ~ /^(rule-|notify-|alarm$|script-r|local-ingress$|ota$|iam-egress$)/ && $3!="127.0.0.1" {
    print $1 " 的端口必须绑定回环" >"/dev/stderr"; failed=1
  }
  {
    k=$2 "/" $4
    wildcard=($3=="0.0.0.0" || $3=="::")
    conflict=used[k,$3]
    if (all[k]!="") conflict=all[k]
    if (wildcard && first[k]!="") conflict=first[k]
    if (conflict!="") {
      print "宿主端口冲突 " k " " conflict " 与 " $1 >"/dev/stderr"
      failed=1
    }
    if (wildcard) all[k]=$1
    first[k]=$1
    used[k,$3]=$1
  }
  END {exit failed}
'
