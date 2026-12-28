#!/usr/bin/env bash
# P3 本地账号、来源代和读取证明代是同一批材料。缺件时禁止在原部署上补发凭据或换代。
set -euo pipefail
export LC_ALL=C
umask 077
dir=${1:?缺少 P3 材料目录}
mkdir -p ./tmp
work=$(mktemp -d ./tmp/p3-init.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
bundle=$work/material
mkdir "$bundle"
nats=(rule_eval rule_sink_default alarm notify_api ingest_plan_maintainer startup_check processor_2)
secrets=(pg_data_writer_password pg_rule_sink_default_password notify_pii_hmac_key)
for user in "${nats[@]}"; do secrets+=("nats_${user}_password"); done
for svc in rule alarm notify scheduler; do secrets+=("${svc}_pagination_key"); done
for user in alarm data_api data_writer; do secrets+=("s3_${user}_secret_key"); done

# 本地编排使用 UUIDv7。头 48 位为毫秒时间戳，保留版本和变体位。
new_epoch() {
  local ms random
  printf -v ms '%012x' "$(date +%s%3N)"
  random=$(openssl rand -hex 10)
  printf '%s-%s-7%s-%x%s-%s' "${ms:0:8}" "${ms:8}" "${random:1:3}" \
    "$((8 | (16#${random:4:1} & 3)))" "${random:5:3}" "${random:8}"
}

if [[ ! -e $dir && ! -L $dir ]]; then
  for name in "${secrets[@]}"; do openssl rand -hex 32 | tr -d '\n' >"$bundle/$name"; done
  for service in rule alarm notify; do
    printf '1:' >"$bundle/${service}_kek"
    openssl rand -base64 32 | tr -d '\n' >>"$bundle/${service}_kek"
  done
  for epoch in source_epoch proof_epoch; do new_epoch >"$bundle/$epoch"; done
  chmod 0644 "$bundle"/*
  # 离线作业按需从宿主机提供凭据，常驻容器无需读取此文件。
  openssl rand -hex 32 | tr -d '\n' >"$bundle/nats_ingest_recovery_password"
  mv -T --no-clobber "$bundle" "$dir"
fi

invalid() {
  echo "P3 开发材料 $1 缺失、重复或格式非法，请从同一份本地备份恢复" >&2
  exit 1
}

[[ -d $dir && ! -L $dir ]] || invalid p3
declare -A seen=()
check_material() {
  local name=$1 path="$dir/$1" value
  [[ -f $path && ! -L $path && $(wc -c <"$path") == "$2" ]] || invalid "$name"
  value=$(<"$path")
  [[ $value =~ $3 && ! -v 'seen[$value]' ]] || invalid "$name"
  seen[$value]=$name
}
for name in "${secrets[@]}"; do check_material "$name" 64 '^[0-9a-f]{64}$'; done
for name in rule alarm notify; do check_material "${name}_kek" 46 '^1:[A-Za-z0-9+/]{43}=$'; done
for epoch in source_epoch proof_epoch; do
  check_material "$epoch" 36 '^[a-f0-9]{8}-[a-f0-9]{4}-7[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$'
done

# 仅已完整部署旧 ACL 的项目可以首次增发离线账号。新 ACL 丢失口令仍须恢复备份。
recovery=nats_ingest_recovery_password
if [[ ! -e $dir/$recovery && ! -L $dir/$recovery && ! -e $dir/nats-recovery.env && ! -L $dir/nats-recovery.env ]]; then
  for cfg in "$dir"/nats-{server,load}.conf; do
    [[ -f $cfg && ! -L $cfg ]] || invalid "$recovery"
    grep -Fq '{ user: ingest-plan-maintainer,' "$cfg" || invalid "$recovery"
    if grep -Fq 'INGEST_RECOVERY_PERMISSIONS' "$cfg"; then invalid "$recovery"; fi
  done
  openssl rand -hex 32 | tr -d '\n' >"$work/$recovery"
  mv -T --no-clobber "$work/$recovery" "$dir/$recovery"
fi
check_material "$recovery" 64 '^[0-9a-f]{64}$'
[[ $(stat -c %a "$dir/$recovery") =~ ^[46]00$ ]] || invalid "$recovery"
printf 'IOT_NATS_INGEST_RECOVERY_PASSWORD=%s\n' "$(<"$dir/$recovery")" >"$work/nats-recovery.env"

# 只有 NATS、SeaweedFS 和隔离的验收工具拿到同一中间件的整组口令。
for user in "${nats[@]}"; do
  printf 'IOT_NATS_%s_PASSWORD=%s\n' "${user^^}" "$(<"$dir/nats_${user}_password")" >>"$work/nats.env"
done
for user in alarm data_api data_writer; do
  printf 'IOT_S3_%s_SECRET_KEY=%s\n' "${user^^}" "$(<"$dir/s3_${user}_secret_key")" >>"$work/s3.env"
done
# 用当前代和项目允许的租户渲染 ACL。服务口令仍由 NATS 在启动时读取。
"$(dirname "$0")/../nats/render-p3.sh" "$(<"$dir/source_epoch")" "${IOT_P3_DELIVERY_TENANTS:?缺少转发租户}" >"$work/nats-server.conf"
"$(dirname "$0")/../nats/render-p3.sh" "$(<"$dir/source_epoch")" "$IOT_P3_DELIVERY_TENANTS" dual >"$work/nats-load.conf"
chmod 0644 "$work/nats-server.conf" "$work/nats-load.conf"
generated=(nats.env nats-recovery.env s3.env nats-server.conf nats-load.conf)
for file in "${generated[@]}"; do
  [[ ! -L $dir/$file && ( ! -e $dir/$file || -f $dir/$file ) ]] || invalid "$file"
done
for file in "${generated[@]}"; do
  if ! cmp -s "$work/$file" "$dir/$file"; then mv -f -- "$work/$file" "$dir/$file"; fi
done
"$(dirname "$0")/init-mqtt.sh" "$dir" gateway
