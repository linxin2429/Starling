#!/bin/sh
# SeaweedFS 启动脚本：根据环境变量生成 S3 身份配置后以 `weed server -s3` 方式启动（ADR-0013）。
#
# S3 身份：
#   admin   全部权限：建桶、生命周期等运维操作（s3-init、iotctl、smoke 使用）
#   iot-app 业务服务使用：仅对平台的 6 个非导出 bucket 读、写、列举、打标签，不能建删桶
#   iot-device、iot-alarm、iot-data-api 仅允许各自的租户路径。iot-data-writer 仅读取降采样暂存。
set -eu

: "${IOT_S3_ADMIN_ACCESS_KEY:?缺少 IOT_S3_ADMIN_ACCESS_KEY}"
: "${IOT_S3_ADMIN_SECRET_KEY:?缺少 IOT_S3_ADMIN_SECRET_KEY}"
: "${IOT_S3_APP_ACCESS_KEY:?缺少 IOT_S3_APP_ACCESS_KEY}"
: "${IOT_S3_APP_SECRET_KEY:?缺少 IOT_S3_APP_SECRET_KEY}"
: "${IOT_S3_DEVICE_ACCESS_KEY:?缺少 IOT_S3_DEVICE_ACCESS_KEY}"
: "${IOT_S3_DEVICE_SECRET_KEY:?缺少 IOT_S3_DEVICE_SECRET_KEY}"

# 平台 bucket（设计文档 §5.5），与 init-buckets.sh 保持一致
# 通用身份无权访问导出桶。固定首段长度，避免 * 匹配其他服务暂存键里的嵌套路径。
# 完整 UUID 由 pkg/oss 校验。
: "${IOT_S3_ALARM_SECRET_KEY:?缺少 IOT_S3_ALARM_SECRET_KEY}"
: "${IOT_S3_DATA_API_SECRET_KEY:?缺少 IOT_S3_DATA_API_SECRET_KEY}"
: "${IOT_S3_DATA_WRITER_SECRET_KEY:?缺少 IOT_S3_DATA_WRITER_SECRET_KEY}"
tenant='????????-????-????-????-????????????'
BUCKETS="iot-firmware iot-files iot-video iot-edge iot-archive iot-observability"

app_actions=""
for b in $BUCKETS; do
  for a in Read Write List Tagging; do
    app_actions="${app_actions}${app_actions:+, }\"${a}:${b}\""
  done
done

conf_dir=/run/iot-seaweedfs
mkdir -p "$conf_dir"
umask 0077
cat >"$conf_dir/s3.json" <<JSON
{
  "identities": [
    {
      "name": "admin",
      "credentials": [{"accessKey": "${IOT_S3_ADMIN_ACCESS_KEY}", "secretKey": "${IOT_S3_ADMIN_SECRET_KEY}"}],
      "actions": ["Admin", "Read", "Write", "List", "Tagging"]
    },
    {
      "name": "iot-app",
      "credentials": [{"accessKey": "${IOT_S3_APP_ACCESS_KEY}", "secretKey": "${IOT_S3_APP_SECRET_KEY}"}],
      "actions": [${app_actions}]
    },
    {
      "name": "iot-device",
      "credentials": [{"accessKey": "${IOT_S3_DEVICE_ACCESS_KEY}", "secretKey": "${IOT_S3_DEVICE_SECRET_KEY}"}],
      "actions": ["Read:iot-exports/$tenant/device/*", "Write:iot-exports/$tenant/device/*"]
    },
    {
      "name": "iot-alarm",
      "credentials": [{"accessKey": "iot-alarm", "secretKey": "${IOT_S3_ALARM_SECRET_KEY}"}],
      "actions": ["Read:iot-exports/$tenant/alarm/*", "Write:iot-exports/$tenant/alarm/*"]
    },
    {
      "name": "iot-data-api",
      "credentials": [{"accessKey": "iot-data-api", "secretKey": "${IOT_S3_DATA_API_SECRET_KEY}"}],
      "actions": ["Read:iot-exports/$tenant/data/*", "Write:iot-exports/$tenant/data/*"]
    },
    {
      "name": "iot-data-writer",
      "credentials": [{"accessKey": "iot-data-writer", "secretKey": "${IOT_S3_DATA_WRITER_SECRET_KEY}"}],
      "actions": ["Read:iot-exports/$tenant/data/rollup/*"]
    }
  ]
}
JSON

# -ip 为集群内对外通告的地址（compose 服务名），-ip.bind 监听全部网卡；单卷上限 1GB 适合本地磁盘
exec /usr/bin/weed -logtostderr=true server \
  -dir=/data \
  -ip=seaweedfs -ip.bind=0.0.0.0 \
  -master.volumeSizeLimitMB=1024 -volume.max=0 \
  -filer \
  -s3 -s3.port=8333 -s3.config="$conf_dir/s3.json" \
  -metricsPort=9327
