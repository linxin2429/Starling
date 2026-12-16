#!/usr/bin/env bash
# 演示产品种子（make seed 在 iam seed demo 之后执行；product 设计 §20 Q7、遗留 L-26）：经 apigw 北向 REST 以 demo 租户
# 管理员登录，幂等地创建演示产品「演示水泵」（品类「水泵」的标准模板），发布物模型 v1 并发布产品。
#
# 只经公开 API 写入（不直连 product 库）：product 没有按租户编码解析租户 ID 的能力，也不提供运维写入子命令。
# 重复执行时按显示名找到已有产品，只补齐尚未完成的步骤（物模型未发布、产品未发布）；任一步骤失败即输出错误原因并非零退出。
# 口令与访问令牌只经临时文件传给 curl（请求体 @文件、请求头 @文件），不出现在进程参数中。
#
# 依赖：bash、curl ≥ 7.55（与 smoke.sh 相同，不依赖 jq）。
# 环境变量：
#   ENV_FILE    口令与端口文件，默认 deploy/compose/.env（读取 IOT_APIGW_HTTP_PORT、IOT_IAM_SEED_PASSWORD）
#   APIGW_URL   apigw 北向地址，默认 http://127.0.0.1:${IOT_APIGW_HTTP_PORT}
set -Eeuo pipefail
# shellcheck source=deploy/compose/seed-common.sh
source "$(dirname "$0")/seed-common.sh"

# 迁移内置并带标准模板的品类「水泵」（services/product/internal/data/migrations 的品类树种子）
readonly CATEGORY="categories/00000000-0000-7000-8100-000000000006"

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
