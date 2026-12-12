#!/bin/sh
# 平台 bucket 初始化（s3-init 一次性容器执行，幂等）：经 S3 API 以 admin 身份创建设计文档 §5.5 中的 7 个 bucket，
# 并为临时数据的 bucket 配置生命周期规则（ADR-0013 约定 5）。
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

# iot-exports（导入导出等临时文件，device 设计第 8.5 节）：对象 7 天后过期；未完成的分片上传 1 天后中止。
# 整体覆盖写入，重复执行结果相同。SeaweedFS 4.52 只保存规则，由 `weed admin` + `weed worker -jobType=s3_lifecycle`
# 执行；本地全栈没有运行这两个进程，规则不会生效，残留对象由 `make clean-data CONFIRM=1` 清空（实测见 docs/0061 第 2.3 节）。
aws s3api put-bucket-lifecycle-configuration --bucket iot-exports --lifecycle-configuration '{
  "Rules": [
    {"ID": "expire-after-7-days", "Status": "Enabled", "Filter": {"Prefix": ""}, "Expiration": {"Days": 7}},
    {"ID": "abort-incomplete-multipart-after-1-day", "Status": "Enabled", "Filter": {"Prefix": ""},
     "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}
  ]
}'
echo "s3-init: 已配置 iot-exports 的生命周期规则"
