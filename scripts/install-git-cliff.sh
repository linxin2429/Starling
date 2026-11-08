#!/usr/bin/env bash
# 安装固定版本的 git-cliff（CHANGELOG 生成工具，Rust 实现，无法纳入 Go 的 tools 模块）。
# 从官方 GitHub Release 下载对应平台的发布包，校验固定的 SHA-256 后安装到指定目录。
#   用法：scripts/install-git-cliff.sh <安装目录>
# 升级步骤：修改 VERSION，并用 gh api repos/orhun/git-cliff/releases/tags/v<版本> 查询各平台发布包的 digest 更新下表。
set -euo pipefail

cd "$(dirname "$0")/.."

readonly VERSION="2.14.2"
readonly BASE_URL="https://github.com/orhun/git-cliff/releases/download/v${VERSION}"

fail() {
  echo "✗ $*" >&2
  exit 1
}

[[ $# -eq 1 ]] || fail "用法：$0 <安装目录>"
bin_dir=$1
target="$bin_dir/git-cliff"

if [[ -x "$target" ]] && [[ "$("$target" --version 2>/dev/null)" == "git-cliff ${VERSION}" ]]; then
  echo "✓ git-cliff ${VERSION} 已安装"
  exit 0
fi

case "$(uname -s)/$(uname -m)" in
  Linux/x86_64 | Linux/amd64)
    triple="x86_64-unknown-linux-musl"
    sha256="fa21e2fc70046fcfd0e43e5e4613873ab799aff3d9dc8559c00d31b270e417d0"
    ;;
  Linux/aarch64 | Linux/arm64)
    triple="aarch64-unknown-linux-musl"
    sha256="4be21b21ec9699af4d330b224aeba8a41d41d8f5b351ca2da8a9ea2bdc36380f"
    ;;
  Darwin/x86_64)
    triple="x86_64-apple-darwin"
    sha256="4e647d2deb152aca1e987f225cf42b080b991dd98f3bce4027ef95446d982ac3"
    ;;
  Darwin/arm64)
    triple="aarch64-apple-darwin"
    sha256="a0be97e237d440d34c5e508ec21d070b2c85cbb8be48a46a56f9a4e8bd247f05"
    ;;
  *)
    fail "不支持的平台：$(uname -s)/$(uname -m)"
    ;;
esac

archive="git-cliff-${VERSION}-${triple}.tar.gz"
mkdir -p "$bin_dir" .cache
work=$(mktemp -d "$PWD/.cache/git-cliff.XXXXXX")
trap 'rm -rf "$work"' EXIT

echo ">> 下载 ${archive}"
curl -fsSL --retry 3 -o "$work/$archive" "$BASE_URL/$archive"

if command -v sha256sum >/dev/null 2>&1; then
  actual=$(sha256sum "$work/$archive" | awk '{print $1}')
else
  actual=$(shasum -a 256 "$work/$archive" | awk '{print $1}')
fi
[[ "$actual" == "$sha256" ]] || fail "git-cliff 发布包 SHA-256 不匹配：期望 $sha256，实际 $actual"

tar -xzf "$work/$archive" -C "$work" "git-cliff-${VERSION}/git-cliff"
install -m 0755 "$work/git-cliff-${VERSION}/git-cliff" "$target"
echo "✓ git-cliff ${VERSION} -> $target"
