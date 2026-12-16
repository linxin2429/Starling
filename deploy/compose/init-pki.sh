#!/usr/bin/env bash
# make env 的本地 PKI 材料。只引导完全不存在的目录，拒绝拼接不同批次的密钥和证书。
set -Eeuo pipefail
umask 077

iotctl=$1
dir=$2
export IOT_IOTCTL_ENV=dev IOT_IOTCTL_KMS__PROVIDER=local

use_kek() {
  export IOT_IOTCTL_KMS__LOCAL__KEYS_FILE="$1/kek.keys"
  export IOT_IOTCTL_KMS__LOCAL__PRIMARY_FILE="$1/kek.primary"
}

if [[ ! -e $dir && ! -L $dir ]]; then
  echo ">> 初始化本地 PKI 的独立口令、KEK 和 CA"
  # 临时目录与仓库位于同一文件系统，整套材料准备好再发布。
  mkdir -p ./tmp
  stage=$(mktemp -d ./tmp/pki-init.XXXXXXXX)
  trap 'rm -rf -- "$stage"' EXIT
  for name in pg_importer_password nats_pki_password pagination_key; do
    od -An -N32 -tx1 /dev/urandom | tr -d ' \n' >"$stage/$name"
  done
  "$iotctl" kek init --dir "$stage/kms"
  use_kek "$stage/kms"
  "$iotctl" ca init --dir "$stage/ca" --org "Starling Local Development" \
    --root-cn "Starling Dev Root CA" --intermediate-cn "Starling Dev Device CA"
  mv -T --no-clobber "$stage" "$dir"
fi

# 容器以非 root 用户读取单个 secret 或中间 CA 密封包。只有宿主机用户可以进入父目录。
[[ -d $dir && ! -L $dir ]] || { echo "PKI 材料目录无效" >&2; exit 1; }
chmod 0700 "$dir"
for name in ca kms nats.env; do
  [[ ! -L $dir/$name ]] || { echo "PKI 材料不能是符号链接" >&2; exit 1; }
done
for name in pg_importer_password nats_pki_password pagination_key; do
  file=$dir/$name
  if [[ ! -f $file || -L $file || $(wc -c <"$file") != 64 ]] || ! grep -Eq '^[a-f0-9]{64}$' "$file"; then
    echo "PKI 材料 $name 缺失或损坏，请从同一批次的本地备份恢复" >&2
    exit 1
  fi
  chmod 0644 "$file"
done
printf 'IOT_NATS_PKI_PASSWORD=%s\n' "$(<"$dir/nats_pki_password")" >"$dir/nats.env"
use_kek "$dir/kms"
"$iotctl" ca verify --dir "$dir/ca" >/dev/null

# 仅投影运行密钥与导入所需文件，根私钥（包括密封文件）始终留在宿主机。
project_file() {
  local source=$1 target=$2
  [[ -f $source && ! -L $source && ! -L $target ]] || { echo "PKI 材料文件无效" >&2; exit 1; }
  # 重跑 make env 时保留不变的文件，不能使正在运行的容器丢失已有挂载。
  if [[ ! -f $target ]] || ! cmp -s "$source" "$target"; then
    install -m 0644 "$source" "$target"
  fi
}
for name in kek.keys kek.primary; do
  project_file "$dir/kms/$name" "$dir/$name"
done
bundle=$dir/import
[[ ! -L $bundle ]] || { echo "PKI 导入目录不能是符号链接" >&2; exit 1; }
mkdir -p "$bundle"
chmod 0755 "$bundle"
check_bundle_file() {
  local name=${1##*/}
  if [[ ! -f $1 || -L $1 || ! $name =~ ^(pki\.json|dek-store\.json|(root|intermediate)-ca-g[0-9]+\.crt|intermediate-ca-g[0-9]+\.key\.sealed)$ ]]; then
    echo "PKI 导入目录包含非预期文件" >&2
    exit 1
  fi
}
shopt -s nullglob dotglob
for file in "$bundle"/*; do
  check_bundle_file "$file"
done
for file in "$dir/ca/"{pki.json,dek-store.json,root-ca-g*.crt,intermediate-ca-g*.crt,intermediate-ca-g*.key.sealed}; do
  check_bundle_file "$file"
  project_file "$file" "$bundle/${file##*/}"
done
