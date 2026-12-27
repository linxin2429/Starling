#!/usr/bin/env bash
# 经 apigw 为 demo 租户的演示水泵创建两台设备。重复执行不更新已有设备，也不轮换密钥。
# 仅在 DEVICE_SEED_EXPORT=1 时额外批量查看，供通用 MQTT 客户端手工连接使用。密钥不进标准输出或命令参数。
set -Eeuo pipefail
# shellcheck source=deploy/compose/seed-common.sh
source "$(dirname "$0")/seed-common.sh"

code=$(find_product)
expect_2xx "查询演示产品" "$code"
product=$(field name)
pk=$(field productKey)
if [[ ! $product =~ ^products/[0-9a-f-]{36}$ || ! $pk =~ ^[a-zA-Z0-9]{8,32}$ ]]; then
  echo "✗ 未找到演示产品，请先运行 seed-product.sh" >&2
  exit 1
fi

names=()
for dn in pump-001 pump-002; do
  code=$(curl -sS --max-time 10 -o "$body" -w '%{http_code}' -G -H "@$hdr" \
    --data-urlencode "filter=product_key=\"$pk\" AND device_name=\"$dn\"" "$APIGW_URL/api/v1/devices")
  expect_2xx "查询演示设备 $dn" "$code"
  name=$(field name)
  if [[ -z $name ]]; then
    code=$(api POST /api/v1/devices "{\"product\":\"$product\",\"deviceName\":\"$dn\",\"displayName\":\"演示水泵 $dn\"}")
    expect_2xx "创建演示设备 $dn" "$code"
    name=$(field name)
    echo "ok   已创建演示设备 $dn"
  else
    echo "ok   演示设备 $dn 已存在"
  fi
  [[ $name =~ ^devices/[0-9a-f-]{36}$ ]] || { echo "✗ 未得到设备资源名" >&2; exit 1; }
  names+=("$name")
done

if [[ ${DEVICE_SEED_EXPORT:-0} == 1 ]]; then
  code=$(api POST /api/v1/devices:batchRevealSecret "{\"names\":[\"${names[0]}\",\"${names[1]}\"]}")
  expect_2xx "导出演示设备密钥" "$code"
  output=$(mktemp "$PWD/tmp/demo-devices.XXXXXX")
  mv "$body" "$output"
  echo "ok   设备凭据文件 $output（仅当前用户可读，使用完请删除）"
fi
