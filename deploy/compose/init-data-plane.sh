#!/usr/bin/env bash
# 首次启动为数据面账号生成独立随机口令。broker 读取 env 文件，服务只读自己的单个 secret。
set -euo pipefail
umask 077
export LC_ALL=C
dir=${1:?缺少 secret 目录}
mkdir -p "$dir"
stage=$(mktemp -d "$dir/.data-plane.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT

# 保留已有的 data-api 口令，升级时不能使正在运行的重放服务失去访问权限。
if [[ -f $dir/nats-data-api.env ]]; then
  IOT_NATS_DATA_API_PASSWORD=$(awk -F= '
    NR != 1 || NF != 2 || $1 != "IOT_NATS_DATA_API_PASSWORD" || !$2 {exit 1}
    {print $2}
    END {if (NR != 1) exit 1}
  ' "$dir/nats-data-api.env") || { echo "nats-data-api.env 格式错误" >&2; exit 1; }
fi

declare -A seen=()
write_user() {
  local envfile=$1 name=$2 var="IOT_${2^^}_PASSWORD" path="$dir/${2}_password" pw
  pw=${!var:-}
  if [[ -z $pw ]]; then
    if [[ -e $path ]]; then
      pw=$(<"$path")
    else
      pw=$(openssl rand -hex 32)
    fi
  fi
  # 两种配置文件均原样写入，拒绝分隔符、换行和会触发 Compose 再次展开的字符。
  if [[ ! $pw =~ ^[a-zA-Z0-9_-]{16,128}$ || -v 'seen[$pw]' ]]; then
    echo "$var 须为独立的 16～128 位字母、数字、下划线或连字符" >&2
    exit 1
  fi
  seen[$pw]=$name
  printf '%s=%s\n' "$var" "$pw" >>"$stage/$envfile"
  printf '%s' "$pw" >"$stage/${name}_password"
  chmod 0644 "$stage/${name}_password"
}

write_user nats-data-api.env nats_data_api
for user in connector processor data_writer command scheduler push; do
  write_user nats-p2.env "nats_$user"
done
for user in processor data_api; do
  write_user valkey-p2.env "valkey_$user"
done
for file in "$stage"/*; do
  target="$dir/${file##*/}"
  if [[ -L $target ]]; then echo "拒绝向符号链接写入开发口令" >&2; exit 1; fi
  if ! cmp -s "$file" "$target"; then mv -f -- "$file" "$target"; fi
done
