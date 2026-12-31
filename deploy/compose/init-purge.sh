#!/usr/bin/env bash
# 独立于已有的 P3 凭据生成，升级时保留原账号、来源代和证明代。
set -euo pipefail
umask 077
dir=${1:?缺少本地凭据目录}
path=$dir/pg_purge_password
if [[ ! -e $path && ! -L $path ]]; then
  tmp=$(mktemp "$dir/.purge.XXXXXXXX")
  trap 'rm -f -- "$tmp"' EXIT
  openssl rand -hex 32 | tr -d '\n' >"$tmp"
  chmod 0644 "$tmp"
  mv -T --no-clobber "$tmp" "$path"
fi
if [[ ! -f $path || -L $path || $(wc -c <"$path") != 64 || ! $(<"$path") =~ ^[0-9a-f]{64}$ ]]; then
  echo '本地清理账号口令格式错误，请检查备份' >&2
  exit 1
fi
