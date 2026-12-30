#!/usr/bin/env bash
# 在独立临时目录验证 make env 的 PKI 材料和重复引导行为，不读写已有的本地密钥。
set -Eeuo pipefail
cd "$(dirname "$0")/.."
umask 077
mkdir -p ./tmp
work=$(mktemp -d ./tmp/pki-env-test.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
export GOTMPDIR="$PWD/tmp" TMPDIR="$PWD/tmp"
go build -trimpath -buildvcs=false -o "$work/iotctl" ./apps/iotctl/cmd/iotctl
init_local_pki() {
  deploy/compose/init-pki.sh "$work/iotctl" "$work/pki" >"$work/out" 2>&1
}
expect_rejected() {
  if init_local_pki; then
    echo "✗ $1 未被拒绝" >&2
    exit 1
  fi
}
init_local_pki
dir=$work/pki
[[ $(stat -c %a "$dir") == 700 && $(stat -c %a "$dir/ca/root-ca-g1.key.sealed") == 600 ]]
[[ -s $dir/import/intermediate-ca-g1.key.sealed && ! -e $dir/import/root-ca-g1.key.sealed ]]
[[ $(find "$dir/import" -type f | wc -l) == 5 ]]
[[ $(sort -u "$dir"/{pg_importer_password,nats_pki_password,pagination_key} | wc -l) == 3 ]]
find "$dir" -type f -print0 | sort -z | xargs -0 sha256sum >"$work/manifest"
init_local_pki
sha256sum --status -c "$work/manifest"
mv "$dir/pg_importer_password" "$work/password"
expect_rejected "导入账号口令缺失"
[[ ! -e $dir/pg_importer_password ]]
mv "$work/password" "$dir/pg_importer_password"
mv "$dir/kms/kek.keys" "$work/keys"
expect_rejected "KEK 缺失"
mv "$work/keys" "$dir/kms/kek.keys"
ln -s ../ca/root-ca-g1.key.sealed "$dir/import/root-ca-g1.key.sealed"
expect_rejected "根私钥出现在导入包中"
unlink "$dir/import/root-ca-g1.key.sealed"
mv "$dir/ca/intermediate-ca-g1.key.sealed" "$work/issuer"
expect_rejected "密封中间私钥缺失"
mv "$work/issuer" "$dir/ca/intermediate-ca-g1.key.sealed"
init_local_pki
sha256sum --status -c "$work/manifest"
echo "✓ PKI 本地材料权限、私钥隔离、重跑保留与拒绝不完整引导通过"
