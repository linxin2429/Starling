#!/usr/bin/env bash
# 本地 MQTT 服务端只使用专用开发根证书，设备证书继续由独立的 PKI 信任链校验。
set -euo pipefail
umask 077
dir=${1:?缺少开发密钥目录}
if [[ -L $dir/mqtt ]]; then echo 'MQTT 目录不能是符号链接' >&2; exit 1; fi
mkdir -p "$dir/mqtt"
chmod 0700 "$dir/mqtt"
for file in "$dir"/mqtt/{server.crt,server.key,trust.pem}; do
  if [[ -L $file || ( -e $file && ! -f $file ) ]]; then
    echo 'MQTT 材料须为普通文件' >&2
    exit 1
  fi
done

# 每次 make env 检查证书有效性、链与公私钥匹配。开发证书临近到期时成套重签。
dest=$dir/mqtt
if [[ -s $dest/trust.pem && -s $dest/server.crt && -s $dest/server.key ]] &&
  openssl x509 -checkend 604800 -noout -in "$dest/server.crt" >/dev/null &&
  openssl verify -CAfile "$dest/trust.pem" -purpose sslserver -verify_hostname connector "$dest/server.crt" >/dev/null &&
  cmp -s <(openssl pkey -in "$dest/server.key" -pubout) <(openssl x509 -in "$dest/server.crt" -noout -pubkey); then
  exit 0
fi

mkdir -p ./tmp
work=$(mktemp -d ./tmp/mqtt-tls.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
openssl req -new -x509 -noenc -newkey ec -pkeyopt ec_paramgen_curve:P-256 -sha256 -days 730 \
  -subj '/CN=Starling Local MQTT Root/O=Starling Local Development' \
  -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
  -keyout "$work/ca.key" -out "$work/trust.pem"
openssl req -new -noenc -newkey ec -pkeyopt ec_paramgen_curve:P-256 -sha256 \
  -subj '/CN=connector/O=Starling Local Development' -keyout "$work/server.key" -out "$work/server.csr"
cat >"$work/extensions" <<'EXT'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,DNS:connector,DNS:connector-1,DNS:connector-2,DNS:connector-load-1,DNS:connector-load-2,DNS:connector-load-3,DNS:connector-load-4,IP:127.0.0.1,IP:::1
EXT
openssl x509 -req -days 365 -in "$work/server.csr" -sha256 -CA "$work/trust.pem" \
  -CAkey "$work/ca.key" -CAcreateserial -extfile "$work/extensions" -out "$work/server.crt"
openssl verify -purpose sslserver -verify_ip 127.0.0.1 -CAfile "$work/trust.pem" "$work/server.crt"
# 只将叶证书私钥挂载到 connector。临时 CA 私钥在退出时删除。
for file in server.key server.crt trust.pem; do
  chmod 0644 "$work/$file"
  mv -f "$work/$file" "$dest/$file"
done
