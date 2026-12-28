#!/usr/bin/env bash
# 只接受规范的 UUIDv7，生成与 iotctl 的来源代、租户清单相同的精确发布权限。
# 业务进程和 NATS 用户均不能提供模板或额外 subject。
set -euo pipefail
export LC_ALL=C
epoch=${1:?缺少来源代}
tenants=${2:?缺少转发租户}
pattern='[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}'
if ! [[ $epoch =~ ^$pattern$ && $tenants =~ ^$pattern(,$pattern)*$ ]]; then
  echo "来源代和转发租户须为标准小写 UUIDv7，租户之间以逗号分隔" >&2
  exit 1
fi
declare -A seen=()
IFS=, read -ra ids <<<"$tenants"
slots=${IOT_P3_SINK_SLOTS:-16}
if ! [[ $slots =~ ^[1-9][0-9]{0,2}$ ]] || (( slots > 256 || ${#ids[@]} > slots )); then
  echo "转发槽位必须在 1～256 范围内且不小于租户数" >&2
  exit 1
fi
subjects=
for id in "${ids[@]}"; do
  key=${id//-/}
  [[ ! -v 'seen[$key]' ]] || { echo "转发租户重复" >&2; exit 1; }
  seen[$key]=1
  subjects+="${subjects:+, }\"sink.$key.*\", \"sub.$key.*\""
done
case ${3:-single} in
  single) replicas=1 ;;
  dual) replicas=2 ;;
  *) echo "不支持的 processor 副本模式" >&2; exit 1 ;;
esac

# 仅在模板内替换占位符，保留 $JS、$KV 和 NATS 环境变量引用。
awk -v replicas="$replicas" -v epoch="${epoch//-/}" -v subjects="$subjects" '
  {n += gsub(/@p3-epoch@/,epoch); m += gsub(/"@p3-delivery@"/,subjects); print}
  # 第二个实例只可使用自己的验证槽，其他权限和主实例一致。
  replicas == 2 && /^PROCESSOR_PERMISSIONS = / {capture=1}
  capture {
    sub(/^PROCESSOR_PERMISSIONS /, "PROCESSOR_2_PERMISSIONS ")
    slots += sub(/[.]verify[.]0"/, ".verify.1\"")
    block=block $0 "\n"
    if ($0 == "}") {print "\n" block; capture=0}
  }
  replicas == 2 && /{ user: processor,/ {
    sub(/user: processor,/, "user: processor-2,")
    sub(/IOT_NATS_PROCESSOR_PASSWORD/, "IOT_NATS_PROCESSOR_2_PASSWORD")
    sub(/PROCESSOR_PERMISSIONS/, "PROCESSOR_2_PERMISSIONS")
    print
    users++
  }
  END {if (n == 0 || m != 1 || (replicas == 2 && (slots != 8 || users != 1))) exit 1}
' "$(dirname "$0")/nats-server.conf"
