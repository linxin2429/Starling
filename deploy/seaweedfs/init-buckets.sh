#!/bin/sh
# 平台 bucket 初始化（s3-init 一次性容器执行，幂等）：经 S3 API 以 admin 身份创建设计文档 §5.5 中的 7 个 bucket。
# 生产环境的 bucket、生命周期与版本化由基础设施即代码或 iotctl 管理，本脚本只用于本地开发。
set -eu

: "${AWS_ENDPOINT_URL:?缺少 AWS_ENDPOINT_URL}"

BUCKETS="iot-firmware iot-files iot-exports iot-video iot-edge iot-archive iot-observability"

for b in $BUCKETS; do
  if aws s3api head-bucket --bucket "$b" >/dev/null 2>&1; then
    echo "s3-init: bucket ${b} 已存在"
  else
    aws s3api create-bucket --bucket "$b" >/dev/null
    echo "s3-init: 已创建 bucket ${b}"
  fi
done
