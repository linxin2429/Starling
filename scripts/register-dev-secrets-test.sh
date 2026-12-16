#!/usr/bin/env bash
# 验证本地摘要登记的持久性与错误处理，目录及测试材料均为一次性。
set -Eeuo pipefail
umask 077
cd "$(dirname "$0")/.."
mkdir -p ./tmp
work=$(mktemp -d ./tmp/register-dev-secrets-test.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
dir=$work/secrets
list=$dir/dev-secret.sha256
mkdir -p "$dir/keys" "$dir/pki/ca"

# 登记脚本只处理 PEM 外层，内部密钥和证书解析由 Go 测试覆盖。
for name in signing.key signing.pub root.crt issuer.crt kek1 kek2; do
  head -c 32 /dev/urandom >"$work/$name"
  sha256sum "$work/$name" | cut -d' ' -f1 >>"$work/expected"
done
pem() {
  printf '%s\n' "-----BEGIN $1-----"
  base64 <"$work/$2"
  printf '%s\n' "-----END $1-----"
}
pem 'PRIVATE KEY' signing.key >"$dir/keys/signing.key"
pem 'PUBLIC KEY' signing.pub >"$dir/keys/signing.pub"
pem CERTIFICATE root.crt >"$dir/pki/ca/root.crt"
pem CERTIFICATE issuer.crt >"$dir/pki/ca/issuer.crt"
printf '2:%s,1:%s' "$(base64 <"$work/kek2")" "$(base64 <"$work/kek1")" >"$dir/pki/kek.keys"
sha256sum "$dir/pki/kek.keys" | cut -d' ' -f1 >>"$work/expected"
head -c 32 /dev/urandom | base64 >"$dir/db_password"
tr -d '\n' <"$dir/db_password" | sha256sum | cut -d' ' -f1 >>"$work/expected"
LC_ALL=C sort -u "$work/expected" >"$work/want"
register() { ./deploy/compose/register-dev-secrets.sh "$dir"; }
register
cmp "$work/want" "$list"
for key in "$dir/keys/"*; do
  grep -Fxq '# Starling Local Development' "$key"
done
register
cmp "$work/want" "$list"

head -c 32 /dev/urandom | base64 -w0 >"$dir/db_password"
sha256sum "$dir/db_password" | cut -d' ' -f1 >>"$work/want"
LC_ALL=C sort -u -o "$work/want" "$work/want"
register
cmp "$work/want" "$list"

cp "$dir/db_password" "$list"
if register >"$work/log" 2>&1 || grep -Fqf "$dir/db_password" "$work/log"; then
  echo '✗ 未拒绝非法清单或回显了凭据' >&2
  exit 1
fi
cmp "$dir/db_password" "$list"
echo '✓ 开发凭据登记、轮换保留和错误脱敏'
