#!/usr/bin/env bash
# make env 最后执行。只登记摘要，轮换或退役开发密钥后继续拒绝旧材料。
set -Eeuo pipefail
umask 077
export LC_ALL=C
shopt -s nullglob
dir=$1
list=$dir/dev-secret.sha256
mkdir -p ./tmp
stage=$(mktemp -d ./tmp/dev-secrets.XXXXXXXX)
trap 'rm -rf -- "$stage"' EXIT

fail() {
  echo "开发材料指纹登记失败，$1" >&2
  exit 1
}

check_file() {
  [[ -f $1 && -s $1 && ! -L $1 ]] || fail "需要非空常规文件：$1"
}

digest() {
  sha256sum | cut -d' ' -f1 >>"$stage/hashes"
}

# 校验旧清单，防止发布混入明文的文件。目录权限由 make env 约束，容器只读挂载单个文件。
if [[ -e $list || -L $list ]]; then
  check_file "$list"
  if ! awk 'length != 64 || /[^[:xdigit:]]/ { exit 1 } { print tolower($0) }' "$list" >"$stage/hashes"; then
    fail "已有清单格式非法"
  fi
fi

# PEM 编码允许前置说明行。整份文件误拷时即使另一台机器未同步清单，也能识别开发用途。
# 摘要针对 DER，重新包装 PEM、移除说明或改变换行不会改变指纹。
mark_key() {
  local path=$1 marker='# Starling Local Development'
  check_file "$path"
  if ! grep -Fxq "$marker" "$path"; then
    { printf '%s\n' "$marker"; cat "$path"; } >"$stage/key"
    chmod 0644 "$stage/key"
    mv -f -- "$stage/key" "$path"
  fi
}

digest_pem() {
  check_file "$1"
  grep -q '^-----BEGIN ' "$1" && grep -q '^-----END ' "$1" || fail "PEM 格式非法：$1"
  sed -n '/^-----BEGIN /,/^-----END /{ /^-----/d; p; }' "$1" | tr -d '\r' | base64 --decode | digest
}

keys=("$dir"/keys/*.key)
(("${#keys[@]}" > 0)) || fail "缺少签名密钥"
for key in "${keys[@]}"; do
  for path in "$key" "${key%.key}.pub"; do
    mark_key "$path"
    digest_pem "$path"
  done
done
if [[ -d $dir/mqtt ]]; then
  for file in trust.pem server.crt server.key; do digest_pem "$dir/mqtt/$file"; done
fi
if [[ -d $dir/p3/tls ]]; then
  for file in ca.crt server.crt server.key; do digest_pem "$dir/p3/tls/$file"; done
fi
if [[ -d $dir/pki ]]; then
  certs=("$dir"/pki/ca/*.crt)
  (("${#certs[@]}" >= 2)) || fail "缺少本地 CA 证书"
  for cert in "${certs[@]}"; do digest_pem "$cert"; done
  check_file "$dir/pki/kek.keys"
fi
if [[ -e $dir/nats-data-api.env ]]; then
  check_file "$dir/nats-data-api.env"
  awk -F= '$1 != "IOT_NATS_DATA_API_PASSWORD" || NF != 2 || !$2 {exit 1} {printf "%s", $2}' \
    "$dir/nats-data-api.env" | digest
fi

# 包含运维手工替换过的本地口令；取值与 pkg/conf 的 *_FILE 处理一致。
for path in "$dir"/*{_password,_key,_token,_kek} "$dir"/pki/*{_password,_key,kek.keys} "$dir"/p3/*{_password,_key,_kek} "$dir"/p4/*{_password,_key}; do
  check_file "$path"
  value=$(<"$path")
  printf '%s' "${value%$'\r'}" | digest
  case "$path" in
    *_kek|*/kek.keys)
      # 每把 KEK 分开登记，版本号与密钥环顺序不影响指纹。
      tr -d '[:space:]' <"$path" | tr ',' '\n' | while IFS=: read -r version encoded || [[ -n $version ]]; do
        [[ $version =~ ^[0-9]+$ && $encoded =~ ^[A-Za-z0-9+/]{43}=$ ]] || fail "密钥环格式非法"
        printf '%s' "$encoded" | base64 --decode | digest
      done
      ;;
  esac
done
sort -u "$stage/hashes" >"$stage/list"
chmod 0644 "$stage/list"
if ! cmp -s "$stage/list" "$list"; then
  mv -f -- "$stage/list" "$list"
fi
