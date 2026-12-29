#!/usr/bin/env bash
# 安装固定版本的 TLA+ 工具（tla2tools.jar，含 TLC 模型检查器，Java 实现）。
#   用法：scripts/install-tla.sh <安装目录>
# 低于 1.7.4 的版本用多个线程检查活性时可能漏报（tlaplus/tlaplus#971），不要降级。
# 升级步骤：修改 version，按官方发布说明中的校验值核对下载的文件，再用 sha256sum 更新 sha。
set -euo pipefail

cd "$(dirname "$0")/.."

readonly version=1.7.4
readonly sha=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
bin=${1:?用法 install-tla.sh 目标目录}

verify_digest() {
  local digest
  if command -v sha256sum >/dev/null; then
    digest=$(sha256sum <"$1") || return 1
  else
    digest=$(shasum -a 256 <"$1") || return 1
  fi
  [[ ${digest%% *} == "$sha" ]]
}

target="$bin/tla2tools.jar"
if [[ -f "$target" && ! -L "$target" ]] && verify_digest "$target"; then
  exit 0
fi
echo ">> 安装 tla2tools v$version"
mkdir -p "$bin" tmp
work=$(mktemp -d "$PWD/tmp/install-tla.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
curl --fail --silent --show-error --location --proto '=https' --retry 3 --connect-timeout 20 --max-time 600 \
  "https://github.com/tlaplus/tlaplus/releases/download/v$version/tla2tools.jar" -o "$work/tla2tools.jar"
verify_digest "$work/tla2tools.jar" || { echo "tla2tools.jar SHA-256 校验失败" >&2; exit 1; }
mv "$work/tla2tools.jar" "$target"
