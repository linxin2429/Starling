#!/usr/bin/env bash
# 数据面口令生成、已有部署升级和错误输入。所有口令仅在本次运行期间有效。
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
mkdir -p tmp
work=$(mktemp -d ./tmp/data-plane-secrets.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
dir=$work/secrets
mkdir "$dir"

generate() {
  env -i PATH="$PATH" "$@" ./deploy/compose/init-data-plane.sh "$dir"
}

fail() {
  echo "数据面口令检查失败，$1" >&2
  exit 1
}

echo ">> 数据面独立凭据的生成与升级"
printf 'IOT_NATS_DATA_API_PASSWORD=%s\n' "$(openssl rand -hex 32)" >"$dir/nats-data-api.env"
cp "$dir/nats-data-api.env" "$work/before"
generate
cmp -s "$work/before" "$dir/nats-data-api.env" || fail "原有重放口令必须保留"
for file in "$dir"/*.env; do
  [[ $(stat -c '%a' "$file") == 600 ]] || fail "broker 环境文件必须由创建者独占"
  while IFS='=' read -r key pw; do
    name=${key#IOT_}
    [[ ${#pw} == 64 && $(<"$dir/${name,,}") == "$pw" ]] || fail "挂载口令与服务端不一致"
  done <"$file"
done
[[ $(sha256sum "$dir"/*_password | cut -d' ' -f1 | sort -u | wc -l) == 9 ]] || fail "九个账号需要独立口令"
sha256sum "$dir"/* >"$work/manifest"
generate
sha256sum --status -c "$work/manifest" || fail "同样的输入应保持口令"

new=$(openssl rand -hex 24)
if generate IOT_NATS_PROCESSOR_PASSWORD="$new" IOT_NATS_CONNECTOR_PASSWORD="$new" 2>"$work/err"; then
  fail "账号复用口令未被拒绝"
fi
if generate IOT_VALKEY_PROCESSOR_PASSWORD="$new"$'\nmalformed' 2>>"$work/err"; then
  fail "换行未被拒绝"
fi
if grep -Fq "$new" "$work/err"; then fail "错误信息包含口令"; fi
sha256sum --status -c "$work/manifest" || fail "验证失败不能改写已有输出"
generate IOT_VALKEY_PROCESSOR_PASSWORD="$new"
[[ $(<"$dir/valkey_processor_password") == "$new" ]] || fail "未更新指定的口令"
if ! grep -Fqx "IOT_VALKEY_PROCESSOR_PASSWORD=$new" "$dir/valkey-p2.env"; then
  fail "broker 没有使用新口令"
fi
echo "✓ 已有口令兼容、隔离、幂等与错误输入检查通过"

[[ $(<"$dir/data_pagination_key") != "$(<"$dir/command_pagination_key")" ]]
sha256sum "$dir"/* >"$work/latest"
if generate IOT_COMMAND_PAGINATION_KEY="$new" IOT_DATA_PAGINATION_KEY="$new" 2>"$work/err"; then
  fail "两个服务复用分页密钥未被拒绝"
fi
if generate IOT_COMMAND_PAGINATION_KEY="$(openssl rand -hex 32)" IOT_DATA_PAGINATION_KEY=short 2>>"$work/err"; then
  fail "过短分页密钥未被拒绝"
fi
sha256sum --status -c "$work/latest" || fail "无效的分页密钥不应导致部分更新"
for name in nats-data-api.env nats_connector_password data_pagination_key; do
  mv "$dir/$name" "$work/regular"
  mkfifo "$dir/$name"
  rc=0
  env -i PATH="$PATH" timeout 5s ./deploy/compose/init-data-plane.sh "$dir" 2>"$work/fifo.err" || rc=$?
  [[ $rc == 1 && -p $dir/$name ]] || fail "读取 $name 前未拒绝命名管道"
  grep -Fq '须为普通文件' "$work/fifo.err" || fail "缺少异常文件类型提示"
  rm -- "$dir/$name"
  mv "$work/regular" "$dir/$name"
done
sha256sum --status -c "$work/latest" || fail "异常文件类型导致部分更新"
mv "$dir/data_pagination_key" "$work/key"
ln -s "$PWD/$work/key" "$dir/data_pagination_key"
if generate IOT_DATA_PAGINATION_KEY="$new" 2>>"$work/err"; then fail "写入符号链接未被拒绝"; fi
sha256sum --status -c "$work/latest" || fail "符号链接指向的文件被改动"
echo "✓ 分页密钥隔离和异常输入检查通过"
