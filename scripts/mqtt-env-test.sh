#!/usr/bin/env bash
# 仅在临时目录生成开发证书，验证用途、轮换与生产防误用清单。
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
mkdir -p tmp
work=$(mktemp -d ./tmp/mqtt-env.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
dir="$work/secrets"
tls=$dir/mqtt
mkdir -p "$dir/keys"

issue() { deploy/compose/init-mqtt.sh "$dir" >"$work/log" 2>&1; }
verify() { openssl verify -CAfile "$tls/trust.pem" "$@" "$tls/server.crt" >/dev/null 2>&1; }
register() { deploy/compose/register-dev-secrets.sh "$dir"; }
fingerprint() {
  sed -n '/^-----BEGIN /,/^-----END /{ /^-----/d; p; }' "$1" | base64 -d | sha256sum | cut -d' ' -f1
}

issue
[[ $(stat -c %a "$tls") == 700 && $(find "$tls" -type f | wc -l) == 3 ]]
for name in localhost connector connector-{1,2} connector-load-{1..4}; do
  verify -purpose sslserver -verify_hostname "$name"
done
for ip in 127.0.0.1 ::1; do verify -purpose sslserver -verify_ip "$ip"; done
if verify -purpose sslclient || verify -verify_hostname other.invalid; then
  echo '✗ 服务端证书用途或域名校验不正确' >&2
  exit 1
fi
sha256sum "$tls"/* >"$work/manifest"
issue
sha256sum --status -c "$work/manifest"
openssl genpkey -algorithm ed25519 -out "$dir/keys/test.key"
openssl pkey -in "$dir/keys/test.key" -pubout -out "$dir/keys/test.pub"
register
for path in "$tls"/*; do grep -Fxq "$(fingerprint "$path")" "$dir/dev-secret.sha256"; done
old=$(fingerprint "$tls/server.key")
cp "$dir/keys/test.key" "$tls/server.key"
issue
verify -purpose sslserver -verify_ip 127.0.0.1
new=$(fingerprint "$tls/server.key")
[[ $new != "$old" ]]
register
for hash in "$new" "$old"; do grep -Fxq "$hash" "$dir/dev-secret.sha256"; done
mv "$tls/server.key" "$work/saved"
ln -s "$PWD/$work/saved" "$tls/server.key"
if issue; then echo '✗ 未拒绝 MQTT 私钥符号链接' >&2; exit 1; fi
[[ $(fingerprint "$work/saved") == "$new" ]]
echo '✓ MQTT 服务端证书域名、用途、幂等、轮换与指纹登记检查通过'
