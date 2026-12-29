#!/usr/bin/env bash
# 独立开发工具。版本、官方 Release 资产名与 SHA-256 一起固定，缓存命中也必须复核。
set -euo pipefail
source scripts/install-cache.sh

tool=${1:?用法 install-deploy-lint.sh squawk|hadolint 目标目录}
bin=${2:?缺少目标目录}
case "$tool" in
  squawk) repo=sbdchd/squawk; version=v2.75.0 ;;
  hadolint) repo=hadolint/hadolint; version=v2.16.1 ;;
  *) echo "未知工具 $tool" >&2; exit 1 ;;
esac
case "$(uname -m)" in
  aarch64|arm64) arch=arm64 ;;
  *) arch=$(uname -m) ;;
esac
case "$tool-$(uname -s)-$arch" in
  squawk-Linux-x86_64) asset=squawk-linux-musl-x64; sha=52aca7f94616f2fee276d6815ed96d34f307e74227166a20ff3f7318d56369ca ;;
  squawk-Linux-arm64) asset=squawk-linux-musl-arm64; sha=a41d3d0d4ef76ff2408e03723c90bdd2ee413f51f1103fc0ec2c1f59eee632c0 ;;
  squawk-Darwin-x86_64) asset=squawk-darwin-x64; sha=d688d4940b29f08a138ffe5a133e781593d790c2b5f8f301865ddbcc4c90fc2f ;;
  squawk-Darwin-arm64) asset=squawk-darwin-arm64; sha=7bf59e81ba20e523cf31bfad4cb2664fec300456bf9014b35cba6d49e5d5c5aa ;;
  hadolint-Linux-x86_64) asset=hadolint-linux-x86_64; sha=a61d39d96e6567f80066a978f37374116392ebae7024f1e09130eb1c96402244 ;;
  hadolint-Linux-arm64) asset=hadolint-linux-arm64; sha=1456de767eff1cdd566a4a2f73d600f98d9f7af7e010212de98b40a02e02802e ;;
  hadolint-Darwin-x86_64) asset=hadolint-macos-x86_64; sha=a92fe0bfefe1d4aa5082c54ad051f1e9c8b5b21f0a9cfa475867ee1cd5882672 ;;
  hadolint-Darwin-arm64) asset=hadolint-macos-arm64; sha=9c04539bd0eb6306b07bb42431013ddc2099f3d3e2363449df11709008d61712 ;;
  *) echo "$tool 无此平台的已验证版本" >&2; exit 1 ;;
esac

target="$bin/$tool"
cache=$(ci_cache_root)/download/$sha
if [[ -f "$target" && ! -L "$target" && -x "$target" ]]; then
  digest=$(tool_digest "$target")
  if [[ $digest == "$sha" ]]; then
    if [[ ! -f $cache ]]; then publish_tool "$target" "$cache"; fi
    exit 0
  fi
fi
mkdir -p "$bin"
work=$(mktemp -d "$bin/.install-deploy-lint.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
if [[ -f $cache ]]; then
  cp "$cache" "$work/$tool"
  digest=$(tool_digest "$work/$tool")
  if [[ $digest == "$sha" ]]; then
    chmod 0755 "$work/$tool"
    mv "$work/$tool" "$bin/"
    exit 0
  fi
fi
echo ">> 安装 $tool $version ($asset)"
curl --fail --silent --show-error --location --proto '=https' --retry 3 --connect-timeout 20 --max-time 600 \
  "https://github.com/$repo/releases/download/$version/$asset" -o "$work/$tool"
digest=$(tool_digest "$work/$tool")
[[ $digest == "$sha" ]] || { echo "$asset SHA-256 校验失败" >&2; exit 1; }
chmod 0755 "$work/$tool"
publish_tool "$work/$tool" "$cache"
mv "$work/$tool" "$bin/"
