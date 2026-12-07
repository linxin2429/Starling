#!/usr/bin/env bash
# 演示产品种子（make seed 在 iam seed demo 之后执行；product 设计 §20 Q7、遗留 L-26）：经 apigw 北向 REST 以 demo 租户
# 管理员登录，幂等地创建演示产品「演示水泵」（品类「水泵」的标准模板），发布物模型 v1 并发布产品。
#
# 只经公开 API 写入（不直连 product 库）：product 没有按租户编码解析租户 ID 的能力，也不提供运维写入子命令。
# 重复执行时按显示名找到已有产品，只补齐尚未完成的步骤（物模型未发布、产品未发布）；任一步骤失败即输出响应体并非零退出。
# 口令与访问令牌只经临时文件传给 curl（请求体 @文件、请求头 @文件），不出现在进程参数中。
#
# 依赖：bash、curl ≥ 7.55（与 smoke.sh 相同，不依赖 jq）。
# 环境变量：
#   ENV_FILE    口令与端口文件，默认 deploy/compose/.env（读取 IOT_APIGW_HTTP_PORT、IOT_IAM_SEED_PASSWORD）
#   APIGW_URL   apigw 北向地址，默认 http://127.0.0.1:${IOT_APIGW_HTTP_PORT}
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
# 迁移内置并带标准模板的品类「水泵」（services/product/internal/data/migrations 的品类树种子）
readonly CATEGORY="categories/00000000-0000-7000-8100-000000000006"
# 新建的 demo 租户进入 apigw 租户状态表之前，租户请求得到 503（apigw 设计 §5.4：outbox 空闲轮询 ≤ 2s、重建最小间隔 5s），
# 与 e2e 的 iamTenantWait 取相同上限
readonly TENANT_WAIT_SECONDS=15

# 请求体、请求头与响应体写入 tmp/ 下仅当前用户可读的临时目录（AGENTS.md §2.5），退出时删除
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/seed-product.XXXXXX")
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

# expect_2xx 在状态码不是 2xx 时输出步骤名与响应体并退出。
expect_2xx() {
  local step=$1 code=$2
  if [[ $code != 2?? ]]; then
    echo "✗ ${step} 失败（HTTP ${code}）：$(head -c 2000 "$body")" >&2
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

# 第一个租户请求兼作等待：只在 503 时重试（只读查询，没有副作用），其余状态码按结果处理
deadline=$((SECONDS + TENANT_WAIT_SECONDS))
while code=$(find_product) && [[ $code == 503 ]] && ((SECONDS < deadline)); do
  sleep 1
done
expect_2xx "查询演示产品（demo 租户是否已进入 apigw 租户状态表？）" "$code"
name=$(field name)
if [[ -z $name ]]; then
  code=$(api POST /api/v1/products "{\"displayName\":\"${DISPLAY_NAME}\",\"description\":\"make seed 创建的演示产品\",\"category\":\"${CATEGORY}\",\"nodeType\":\"NODE_TYPE_DIRECT\"}")
  expect_2xx "创建演示产品" "$code"
  name=$(field name)
  echo "ok   已创建演示产品 ${DISPLAY_NAME}（${name}，productKey $(field productKey)）"
else
  code=$(api GET "/api/v1/${name}")
  expect_2xx "读取演示产品" "$code"
  echo "ok   演示产品 ${DISPLAY_NAME} 已存在（${name}，productKey $(field productKey)）"
fi

if [[ $(field thingModelVersion) == "0" ]]; then
  code=$(api POST "/api/v1/${name}/thingModelDraft:publish" '{"description":"演示产品的首个物模型版本"}')
  expect_2xx "发布物模型" "$code"
  echo "ok   已发布物模型 v$(field version)"
  code=$(api GET "/api/v1/${name}")
  expect_2xx "读取演示产品" "$code"
fi

if [[ $(field state) != "STATE_PUBLISHED" ]]; then
  code=$(api POST "/api/v1/${name}:publish" '{}')
  expect_2xx "发布产品" "$code"
  echo "ok   已发布产品"
fi
echo "ok   演示产品就绪：物模型版本 $(field thingModelVersion)，状态 $(field state)"
