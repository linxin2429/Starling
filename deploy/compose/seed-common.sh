#!/usr/bin/env bash
# 演示种子共用的 REST 客户端。由 seed-product.sh 与 seed-device.sh 引用，登录后凭据只在本次执行中有效。
set -Eeuo pipefail

cd "$(dirname "$0")/../.."

ENV_FILE=${ENV_FILE:-deploy/compose/.env}
if [[ ! -f $ENV_FILE ]]; then
  echo "✗ 未找到 ${ENV_FILE}，请先执行 make up" >&2
  exit 1
fi
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

APIGW_URL=${APIGW_URL:-http://127.0.0.1:${IOT_APIGW_HTTP_PORT:?缺少 IOT_APIGW_HTTP_PORT}}
readonly TENANT=demo USERNAME=admin
readonly DISPLAY_NAME="演示水泵"
# 新建的 demo 租户进入 apigw 租户状态表之前，租户请求得到 503（apigw 设计 §5.4：outbox 空闲轮询 ≤ 2s、重建最小间隔 5s），
# 与 e2e 的 iamTenantWait 取相同上限
readonly TENANT_WAIT_SECONDS=15

# 请求体、请求头与响应体写入 tmp/ 下仅当前用户可读的临时目录（AGENTS.md §2.5），退出时删除
mkdir -p tmp
umask 077
work=$(mktemp -d "$PWD/tmp/seed.XXXXXX")
trap 'rm -rf "$work"' EXIT
body="$work/body" req="$work/req" hdr="$work/hdr"
: >"$hdr"

# json_str 输出 JSON 字符串字面量的内容（转义 \ 与 "）；含控制字符时报错退出。
json_str() {
  local s=$1
  if [[ $s == *[[:cntrl:]]* ]]; then
    echo "✗ 口令含控制字符，无法写入 JSON 请求体" >&2
    exit 1
  fi
  s=${s//\\/\\\\}
  printf '%s' "${s//\"/\\\"}"
}

# api 发送请求：api <方法> <路径> [请求体]；响应体写入 $body，输出 HTTP 状态码。
api() {
  local method=$1 path=$2 data=${3:-}
  local args=(-sS --max-time 10 -o "$body" -w '%{http_code}' -X "$method" -H "Content-Type: application/json" -H "@$hdr")
  if [[ -n $data ]]; then
    printf '%s' "$data" >"$req"
    args+=(--data-binary "@$req")
  fi
  curl "${args[@]}" "${APIGW_URL}${path}"
}

# expect_2xx 在非 2xx 时只输出步骤名、状态码和错误原因，避免回显凭据。
expect_2xx() {
  local step=$1 code=$2
  if [[ $code != 2?? ]]; then
    echo "✗ ${step} 失败（HTTP ${code}）：$(field reason)" >&2
    exit 1
  fi
}

# field 从 $body 中取第一个字符串字段 <key> 的值（protojson 可能在冒号后加空格）。
field() {
  grep -oE "\"$1\": *\"[^\"]*\"" "$body" | head -n1 | sed -E 's/.*: *"([^"]*)"$/\1/' || true
}

# find_product 按显示名查询演示产品（filter 经 curl 编码为查询参数），输出 HTTP 状态码。
find_product() {
  curl -sS --max-time 10 -o "$body" -w '%{http_code}' -G -H "@$hdr" \
    --data-urlencode "filter=display_name = \"${DISPLAY_NAME}\"" "${APIGW_URL}/api/v1/products"
}

password=$(json_str "${IOT_IAM_SEED_PASSWORD:?缺少 IOT_IAM_SEED_PASSWORD}")
code=$(api POST /api/v1/auth:login "{\"tenant\":\"${TENANT}\",\"username\":\"${USERNAME}\",\"password\":\"${password}\"}")
unset password
rm -f "$req"
expect_2xx "demo 租户管理员登录（是否已执行 iam seed demo？）" "$code"
token=$(field accessToken)
[[ -n $token ]] || { echo "✗ 登录响应中没有 accessToken" >&2; exit 1; }
printf 'Authorization: Bearer %s\n' "$token" >"$hdr"
unset token
