#!/usr/bin/env bash
# 新增 OTA 与 IAM 账号后，重复部署不得改换已有口令，密钥不完整时不得另发。
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
mkdir -p tmp
work=$(mktemp -d ./tmp/p4-env.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
dir=$work/p4
init=deploy/compose/init-p4.sh
"$init" "$dir"
[[ $(stat -c %a "$dir") == 700 && $(stat -c %a "$dir/nats.env") == 600 ]]
[[ $(stat -c %a "$dir/nats_ota_password") == 644 ]]
[[ $(<"$dir/nats.env") == "IOT_NATS_OTA_PASSWORD=$(<"$dir/nats_ota_password")" ]]
[[ $(stat -c %a "$dir/s3.env") == 600 && $(stat -c %a "$dir/s3_iam_secret_key") == 644 ]]
[[ $(<"$dir/s3.env") == "IOT_S3_IAM_SECRET_KEY=$(<"$dir/s3_iam_secret_key")" ]]
sha256sum "$dir/nats_ota_password" "$dir/nats.env" "$dir/s3.env" "$dir/s3_iam_secret_key" >"$work/digests"
"$init" "$dir"
sha256sum --status --check "$work/digests"
mv "$dir/s3_iam_secret_key" "$work/s3"
mv "$dir/s3.env" "$work/old.env"
if "$init" "$dir" 2>"$work/err"; then exit 1; fi
grep -q 's3_iam_secret_key' "$work/err"
[[ ! -e $dir/s3_iam_secret_key ]]
mv "$work/s3" "$dir/s3_iam_secret_key"
"$init" "$dir"
sha256sum --status --check "$work/digests"
mv "$dir/nats_ota_password" "$work/saved"
if "$init" "$dir" 2>"$work/err"; then exit 1; fi
grep -q 'nats_ota_password' "$work/err"
[[ ! -e $dir/nats_ota_password ]]
printf 'invalid' >"$dir/nats_ota_password"
if "$init" "$dir" 2>"$work/err"; then exit 1; fi
grep -q 'nats_ota_password' "$work/err"
