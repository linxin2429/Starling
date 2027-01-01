#!/bin/sh
# 平台 bucket 初始化（s3-init 一次性容器执行，幂等）：经 S3 API 以 admin 身份创建设计文档 §5.5 中的 8 个 bucket，
# 并为临时数据的 bucket 配置生命周期规则（ADR-0013 约定 5）。
# 生产环境的 bucket、生命周期与版本化由基础设施即代码或 iotctl 管理，本脚本只用于本地开发。
set -eu

: "${AWS_ENDPOINT_URL:?缺少 AWS_ENDPOINT_URL}"
days=${AUDIT_SEAL_RETENTION_DAYS:-790}
case "$days" in
  0*|*[!0-9]*) echo "AUDIT_SEAL_RETENTION_DAYS 必须为正整数" >&2; exit 1 ;;
esac

BUCKETS="iot-firmware iot-files iot-exports iot-video iot-edge iot-archive iot-observability"

for b in $BUCKETS; do
  if aws s3api head-bucket --bucket "$b" >/dev/null 2>&1; then
    echo "s3-init: bucket ${b} 已存在"
  else
    aws s3api create-bucket --bucket "$b" >/dev/null
    echo "s3-init: 已创建 bucket ${b}"
  fi
done

# 只允许为新桶启用锁。重跑核对保留天数，禁止把更长的保留期降回默认值。
seal=iot-audit-seal
if ! aws s3api head-bucket --bucket "$seal" >/dev/null 2>&1; then
  aws s3api create-bucket --bucket "$seal" --object-lock-enabled-for-bucket >/dev/null
fi
read_lock() {
  aws s3api get-object-lock-configuration --bucket "$seal" \
    --query 'ObjectLockConfiguration.[ObjectLockEnabled,Rule.DefaultRetention.Mode,Rule.DefaultRetention.Days]' --output text
}
retention=$(read_lock)
tab=$(printf '\t')
expected="Enabled${tab}COMPLIANCE${tab}$days"
if [ "$retention" != "$expected" ]; then
  case "$retention" in
    "Enabled${tab}None${tab}None") ;;
    "Enabled${tab}COMPLIANCE${tab}"*)
      [ "${retention##*"$tab"}" -lt "$days" ] || { echo "拒绝缩短已有封口桶保留期" >&2; exit 1; } ;;
    *) echo "封口桶锁配置与预期不符" >&2; exit 1 ;;
  esac
  aws s3api put-object-lock-configuration --bucket "$seal" \
    --object-lock-configuration "ObjectLockEnabled=Enabled,Rule={DefaultRetention={Mode=COMPLIANCE,Days=$days}}"
  [ "$(read_lock)" = "$expected" ] || { echo "封口桶保留配置未生效" >&2; exit 1; }
fi
versioning=$(aws s3api get-bucket-versioning --bucket "$seal" --query Status --output text)
[ "$versioning" = Enabled ] || { echo "封口桶未启用版本" >&2; exit 1; }
echo "s3-init: $seal 已启用 COMPLIANCE 保留 $days 天"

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
