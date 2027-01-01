#!/usr/bin/env bash
# 只在临时目录生成材料。复跑不得换代、补发缺件或把租户文本当成 NATS 模板。
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
mkdir -p tmp
work=$(mktemp -d ./tmp/p3-env.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
dir=$work/p3
tenant=019ba570-0000-7000-8000-000000000001
other=019ba570-0000-7000-8000-000000000002
generate() {
  env -i PATH="$PATH" IOT_P3_DELIVERY_TENANTS="${1-$tenant}" IOT_P3_SINK_SLOTS="${2-16}" timeout 15s deploy/compose/init-p3.sh "$dir" >"$work/log" 2>&1
}
reject() {
  local rc=0
  generate "$@" || rc=$?
  if (( rc != 1 )); then
    echo "P3 非法输入未正确拒绝，退出码 $rc" >&2
    exit 1
  fi
}
generate
[[ $(stat -c %a "$dir") == 700 ]]
for file in "$dir"/*.env; do
  [[ $(stat -c %a "$file") == 600 ]]
  while IFS='=' read -r key value; do
    name=${key#IOT_}
    [[ ${#value} == 64 && $(<"$dir/${name,,}") == "$value" ]]
  done <"$file"
done
[[ $(<"$dir/source_epoch") != "$(<"$dir/proof_epoch")" ]]
[[ $(stat -c %a "$dir/nats_ingest_recovery_password") == 600 ]]
[[ $(wc -l <"$dir/nats-recovery.env") == 1 ]]
grep -q '^IOT_NATS_INGEST_RECOVERY_PASSWORD=' "$dir/nats-recovery.env"
if grep -q 'INGEST_RECOVERY' "$dir/nats.env"; then echo '工具箱不应获得离线补证口令' >&2; exit 1; fi
epoch=$(tr -d '-' <"$dir/source_epoch")
for cfg in "$dir"/nats-{server,load}.conf; do
  grep -Fq '{ user: ingest-recovery, password: $IOT_NATS_INGEST_RECOVERY_PASSWORD, permissions: $INGEST_RECOVERY_PERMISSIONS }' "$cfg"
  grep -Fq "ingest.control.$epoch.7.verify.0" "$cfg"
  grep -Fq "sink.${tenant//-/}.*" "$cfg"
  grep -Fq "sub.${tenant//-/}.*" "$cfg"
  if grep -Fq '@p3-' "$cfg"; then echo 'ACL 模板未完全渲染' >&2; exit 1; fi
done
[[ $(grep -Fc '.verify.1"' "$dir/nats-load.conf") == 8 ]]
if grep -Eq 'processor-2|\.verify\.1"' "$dir/nats-server.conf"; then echo '日常实例可用其他验证槽' >&2; exit 1; fi
sha256sum "$dir"/*{_epoch,_password,_key,_kek,.env,.conf} "$dir"/tls/* >"$work/manifest"
generate
sha256sum --status -c "$work/manifest"
for bad in '' "$tenant,$tenant" "$tenant," "$tenant,>" "$tenant.>" '", ">"' "${tenant/-7/-4}"; do reject "$bad"; done
sha256sum --status -c "$work/manifest"
for slots in 0 1 01 257 1000 -1 0x02; do reject "$tenant,$other" "$slots"; done
sha256sum --status -c "$work/manifest"
generate "$tenant,$other" 2
grep -Fq "sink.${other//-/}.*" "$dir/nats-server.conf"
generate
for material in source_epoch nats_rule_eval_password nats_ingest_recovery_password alarm_kek; do
  mv -- "$dir/$material" "$work/saved"
  reject
  ln -s "$PWD/$work/saved" "$dir/$material"
  reject
  unlink "$dir/$material"
  mkfifo "$dir/$material"
  reject
  unlink "$dir/$material"
  printf 'invalid' >"$dir/$material"
  reject
  mv -f -- "$work/saved" "$dir/$material"
done
# 已经签发的账号即使派生文件也遗失，仍不得悄悄重置。
mv -- "$dir/nats_ingest_recovery_password" "$work/saved"
mv -- "$dir/nats-recovery.env" "$work/saved.env"
reject
mv -- "$work/saved" "$dir/nats_ingest_recovery_password"
mv -- "$work/saved.env" "$dir/nats-recovery.env"
# 旧 ACL 尚无该账号。只增加新身份，已有口令、来源代和证明代保持原值。
(
  cp -R "$dir" "$work/old"
  dir=$work/old
  rm -- "$dir/nats_ingest_recovery_password" "$dir/nats-recovery.env"
  sed -i '/^INGEST_RECOVERY_PERMISSIONS = {/,/^}/d; /{ user: ingest-recovery,/d' "$dir"/nats-{server,load}.conf
  sha256sum "$dir"/*{_epoch,_password,_key,_kek} >"$work/old-keys"
  generate
  sha256sum --status -c "$work/old-keys"
  [[ $(stat -c %a "$dir/nats_ingest_recovery_password") == 600 ]]
  sha256sum "$dir/nats_ingest_recovery_password" "$dir/nats-recovery.env" >"$work/issued"
  generate
  sha256sum --status -c "$work/issued"
)
cp "$dir/proof_epoch" "$work/proof"
cp "$dir/source_epoch" "$dir/proof_epoch"
reject
mv -f -- "$work/proof" "$dir/proof_epoch"
sha256sum --status -c "$work/manifest"
openssl verify -CAfile "$dir/tls/ca.crt" -verify_ip 127.0.0.1 -purpose sslserver "$dir/tls/server.crt" >/dev/null
mkdir "$work/keys"
openssl genpkey -algorithm ed25519 -out "$work/keys/test.key"
openssl pkey -in "$work/keys/test.key" -pubout -out "$work/keys/test.pub"
deploy/compose/register-dev-secrets.sh "$work"
for file in "$dir"/*{_password,_key,_kek}; do
  grep -Fqx "$(sha256sum "$file" | cut -d' ' -f1)" "$work/dev-secret.sha256"
done
echo '✓ P3 口令、来源代、证书、发布 ACL 与拒绝错误输入检查通过'

# 不启动任何容器，模拟宿主网络端口、Docker 映射、地址通配符和协议分离。
ports() {
  jq -nc --arg ip "$1" --arg protocol "$2" --arg port "$3" --arg unit "${4:-local-ingress}" '
    {services:{
      ($unit):{ports:[{host_ip:$ip,protocol:$protocol,published:$port}]},
      "connector-load-1":{network_mode:"host",environment:{
        IOT_CONNECTOR_MQTT__TCP_ADDR:"127.0.0.1:1883",
        IOT_CONNECTOR_GRPC__ADDR:"127.0.0.1:19021",
        IOT_CONNECTOR_APP__ADMIN__ADDR:"172.17.0.1:19121"
      }},
      "shared":{ports:[{host_ip:"0.0.0.0",protocol:"tcp",published:"18085"}]}
    }}' | deploy/compose/check-ports.sh
}
ports 127.0.0.1 tcp 18443
ports 127.0.0.1 udp 1883
ports 127.0.0.1 tcp 19121
for conflict in 1883 19021 18085 0 65536; do
  if ports 127.0.0.1 tcp "$conflict" 2>/dev/null; then echo "错误端口未被拒绝" >&2; exit 1; fi
done
for unit in local-ingress ota iam-egress; do
  ports 127.0.0.1 tcp 18443 "$unit"
  if ports 0.0.0.0 tcp 18443 "$unit" 2>/dev/null; then echo "$unit 不能公开绑定" >&2; exit 1; fi
done
echo '✓ 编排端口冲突与回环限制检查通过'
