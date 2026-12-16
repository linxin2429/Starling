#!/bin/sh
# SeaweedFS 启动脚本：根据环境变量生成 S3 身份配置后以 `weed server -s3` 方式启动（ADR-0013）。
#
# S3 身份：
#   admin   全部权限：建桶、生命周期等运维操作（s3-init、iotctl、smoke 使用）
#   iot-app 业务服务使用：仅对平台的 7 个 bucket 读、写、列举、打标签，不能建删桶
#   iot-device 仅允许导入导出的 iot-exports 桶
set -eu

: "${IOT_S3_ADMIN_ACCESS_KEY:?缺少 IOT_S3_ADMIN_ACCESS_KEY}"
: "${IOT_S3_ADMIN_SECRET_KEY:?缺少 IOT_S3_ADMIN_SECRET_KEY}"
: "${IOT_S3_APP_ACCESS_KEY:?缺少 IOT_S3_APP_ACCESS_KEY}"
: "${IOT_S3_APP_SECRET_KEY:?缺少 IOT_S3_APP_SECRET_KEY}"
: "${IOT_S3_DEVICE_ACCESS_KEY:?缺少 IOT_S3_DEVICE_ACCESS_KEY}"
: "${IOT_S3_DEVICE_SECRET_KEY:?缺少 IOT_S3_DEVICE_SECRET_KEY}"

# 平台 bucket（设计文档 §5.5），与 init-buckets.sh 保持一致
BUCKETS="iot-firmware iot-files iot-exports iot-video iot-edge iot-archive iot-observability"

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
      "actions": ["Read:iot-exports", "Write:iot-exports", "List:iot-exports"]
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
