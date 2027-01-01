#!/usr/bin/env bash
# P4 本地 NATS 和 S3 身份单独成套生成，升级时不改写 P3 的口令和来源代。
set -euo pipefail
export LC_ALL=C
umask 077
dir=${1:?缺少 P4 材料目录}
mkdir -p ./tmp
stage=$(mktemp -d ./tmp/p4-init.XXXXXXXX)
trap 'rm -rf -- "$stage"' EXIT
materials=(nats_ota_password s3_iam_secret_key)
if [[ ! -e $dir && ! -L $dir ]]; then
  mkdir "$stage/p4"
  for name in "${materials[@]}"; do
    openssl rand -hex 32 | tr -d '\n' >"$stage/p4/$name"
    chmod 0644 "$stage/p4/$name"
  done
  mv -T --no-clobber "$stage/p4" "$dir"
fi
declare -A seen=()
for name in "${materials[@]}"; do
  file=$dir/$name
  if [[ ! -d $dir || -L $dir || ! -f $file || -L $file || $(stat -c %s "$file") != 64 || ! $(<"$file") =~ ^[0-9a-f]{64}$ ]]; then
    echo "P4 开发材料缺失或非法，请从同一份本地备份恢复 $name" >&2
    exit 1
  fi
  value=$(<"$file")
  if [[ -v 'seen[$value]' ]]; then echo "P4 开发材料重复：$name" >&2; exit 1; fi
  seen[$value]=$name
done
printf 'IOT_NATS_OTA_PASSWORD=%s\n' "$(<"$dir/nats_ota_password")" >"$stage/nats.env"
printf 'IOT_S3_IAM_SECRET_KEY=%s\n' "$(<"$dir/s3_iam_secret_key")" >"$stage/s3.env"
mv -fT -- "$stage/nats.env" "$dir/nats.env"
mv -fT -- "$stage/s3.env" "$dir/s3.env"
