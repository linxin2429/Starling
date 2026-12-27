#!/usr/bin/env bash
# 本文件由 run.sh 和 instance.sh 共用。先验证原始字符串，再做端口运算。
push_port_value() {
  [[ "$1" =~ ^[1-9][0-9]{0,4}$ ]] && (( $1 <= 65535 )) && return 0
  echo "推送专项端口必须为 1 到 65535 的十进制整数。" >&2
  return 2
}

configure_push_ports() {
  local port slot
  local -A used=()
  export IOT_LOAD_PUSH_HTTP_PORT=${IOT_LOAD_PUSH_HTTP_PORT:-18083}
  export IOT_LOAD_PUSH_ADMIN_PORT=${IOT_LOAD_PUSH_ADMIN_PORT:-19096}
  export IOT_LOAD_TOXIPROXY_PORT=${IOT_LOAD_TOXIPROXY_PORT:-18474}
  push_port_value "$IOT_LOAD_TOXIPROXY_PORT" || return 2
  export IOT_LOAD_TOXIPROXY_PROXY_PORT=${IOT_LOAD_TOXIPROXY_PROXY_PORT:-$((IOT_LOAD_TOXIPROXY_PORT + 1))}
  for port in "$IOT_LOAD_PUSH_HTTP_PORT" "$IOT_LOAD_PUSH_ADMIN_PORT" "$IOT_LOAD_TOXIPROXY_PROXY_PORT"; do
    push_port_value "$port" || return 2
  done
  push_ports=()
  for slot in 0 1 2; do
    push_ports+=("$((IOT_LOAD_PUSH_HTTP_PORT + slot))" "$((IOT_LOAD_PUSH_ADMIN_PORT + slot))")
  done
  for port in "${push_ports[@]}" "$IOT_LOAD_TOXIPROXY_PORT" "$IOT_LOAD_TOXIPROXY_PROXY_PORT"; do
    push_port_value "$port" || return 2
    if [[ -n "${used[$port]:-}" ]]; then
      echo "推送专项端口重复 $port。" >&2
      return 2
    fi
    used[$port]=yes
  done
  if [[ " ${IOT_PUSH_CASES:-} " = *" blackhole "* ]]; then
    push_ports+=("$IOT_LOAD_TOXIPROXY_PORT" "$IOT_LOAD_TOXIPROXY_PROXY_PORT")
  fi
}

# 只读检查本机所有 TCP 监听，避免向占用端口的其他项目发送 HTTP 请求。
# 停止本项目原 push 前仅允许它自己的两个精确映射，停止后再次检查全部端口。
check_push_ports() {
  local sockets local_addr port
  sockets=$(ss -H -ltn) || return 2
  while read -r _ _ _ local_addr _; do
    [[ -n "$local_addr" ]] || continue
    if [[ "$local_addr" = "${previous_http:-}" || "$local_addr" = "${previous_admin:-}" ]]; then
      continue
    fi
    for port in "$@"; do
      if [[ "${local_addr##*:}" = "$port" ]]; then
        echo "推送专项端口 $port 已占用，拒绝连接。请配置独立的宿主端口。" >&2
        return 2
      fi
    done
  done <<<"$sockets"
}
