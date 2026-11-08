#!/usr/bin/env bash
# TDengine 业务账号初始化（tdengine-init 一次性容器执行，幂等）。
#
# - root 口令由镜像入口脚本在首次初始化时按 TAOS_ROOT_PASSWORD 设置；本脚本只经 taosAdapter REST 创建业务账号。
# - 写入与查询使用不同账号（设计文档 §5.5「租户隔离」）：iot_writer 供 data-writer，iot_reader 供 data-api。
# - 库与超级表由 data 服务的 schema 管理器创建（database-tdengine.md），库级授权（GRANT）随库创建一起由
#   iotctl / data 服务执行，因此这里只建账号、不授权。
set -Eeuo pipefail

: "${TDENGINE_REST_URL:?缺少 TDENGINE_REST_URL}"
: "${TAOS_ROOT_PASSWORD:?缺少 TAOS_ROOT_PASSWORD}"
: "${IOT_TDENGINE_WRITER_PASSWORD:?缺少 IOT_TDENGINE_WRITER_PASSWORD}"
: "${IOT_TDENGINE_READER_PASSWORD:?缺少 IOT_TDENGINE_READER_PASSWORD}"

# rest_sql 以 root 身份执行一条 SQL，返回响应 JSON；code 非 0 时输出错误并失败。
rest_sql() {
  local sql=$1 resp
  resp=$(curl -sS --fail-with-body --max-time 10 -u "root:${TAOS_ROOT_PASSWORD}" \
    --data-binary "$sql" "${TDENGINE_REST_URL}/rest/sql")
  if ! grep -q '"code":0' <<<"$resp"; then
    echo "tdengine-init: SQL 执行失败：${resp}" >&2
    return 1
  fi
  printf '%s' "$resp"
}

# ensure_user 创建账号；已存在时同步口令。口令中的单引号按 SQL 规则转义。
ensure_user() {
  local name=$1 password=${2//\'/\'\'} resp
  resp=$(rest_sql "SELECT name FROM information_schema.ins_users WHERE name = '${name}'")
  if grep -q '"rows":0' <<<"$resp"; then
    rest_sql "CREATE USER ${name} PASS '${password}' SYSINFO 0" >/dev/null
    echo "tdengine-init: 已创建账号 ${name}"
  else
    rest_sql "ALTER USER ${name} PASS '${password}'" >/dev/null
    echo "tdengine-init: 账号 ${name} 已存在，已同步口令"
  fi
}

ensure_user iot_writer "$IOT_TDENGINE_WRITER_PASSWORD"
ensure_user iot_reader "$IOT_TDENGINE_READER_PASSWORD"
