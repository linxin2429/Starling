#!/usr/bin/env bash
# 首次启动为数据面账号生成独立随机口令。broker 读取 env 文件，服务只读自己的单个 secret。
set -euo pipefail
umask 077
export LC_ALL=C
dir=${1:?缺少 secret 目录}
mkdir -p "$dir"
stage=$(mktemp -d "$dir/.data-plane.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT

# 已有文件会作为输入复用。读取前排除链接、目录和管道，避免初始化挂起。
check_path() {
  if [[ -L $1 || ( -e $1 && ! -f $1 ) ]]; then
    echo "开发材料目标须为普通文件" >&2
    exit 1
  fi
}

# 保留已有的 data-api 口令，升级时不能使正在运行的重放服务失去访问权限。
check_path "$dir/nats-data-api.env"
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
  check_path "$path"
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

# 分页令牌使用各服务独立的随机密钥，保留上次生成的值以支持重启前后的令牌。
for service in command data; do
  var=IOT_${service^^}_PAGINATION_KEY
  file=$dir/${service}_pagination_key
  check_path "$file"
  value=${!var:-}
  if [[ -z $value ]]; then
    if [[ -e $file ]]; then value=$(<"$file"); else value=$(openssl rand -hex 32); fi
  fi
  if (( ${#value} < 32 )) || [[ $value == *$'\n'* || $value == *$'\r'* ]]; then
    echo "$var 须为至少 32 个字符的单行值" >&2
    exit 1
  fi
  if [[ $service == data && $value == "$(<"$stage/command_pagination_key")" ]]; then
    echo 'command 和 data 应使用不同的分页密钥' >&2
    exit 1
  fi
  file=$stage/${service}_pagination_key
  printf '%s' "$value" >"$file"
  chmod 0644 "$file"
done

# 验证全部输入后再更新，拒绝覆盖链接和非常规文件。
for file in "$stage"/*; do
  check_path "$dir/${file##*/}"
done
for file in "$stage"/*; do
  target="$dir/${file##*/}"
  if ! cmp -s "$file" "$target"; then mv -f -- "$file" "$target"; fi
done
