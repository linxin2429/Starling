#!/usr/bin/env bash
# Mermaid 渲染校验：渲染仓库中所有 Markdown 的 Mermaid 代码块，任一失败即退出非零。
# mermaid 与 Chromium 来自 mermaid-cli：优先使用 Docker 镜像（可复现、无需本机 Chromium），无 Docker 时使用 npx。
set -euo pipefail

cd "$(dirname "$0")/.."

readonly MMDC_IMAGE="minlag/mermaid-cli:12.0.1"
# 镜像内的 npm 包版本为 12.0.0，npm 上没有 12.0.1
readonly MMDC_NPM="@mermaid-js/mermaid-cli@12.0.0"

# 收集包含行首 ```mermaid 围栏的 Markdown 文件
mapfile -t files < <(grep -rlE '^\s*```mermaid' --include='*.md' . \
  --exclude-dir=node_modules --exclude-dir=.git --exclude-dir=.cache \
  --exclude-dir=gen --exclude-dir=third_party --exclude-dir=bin \
  --exclude-dir=.worktree --exclude-dir=tmp --exclude-dir=.claude | sed 's|^\./||' | sort)

if ((${#files[@]} == 0)); then
  echo "✓ 未发现 Mermaid 图"
  exit 0
fi

mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/check-mermaid.XXXXXX")
trap 'rm -rf "$work"' EXIT

# 逐个提取 Mermaid 代码块为独立 .mmd 文件，记录来源以便定位
idx=0
: >"$work/index.tsv"
for f in "${files[@]}"; do
  awk -v out="$work" -v src="$f" -v base="$idx" '
    !inblk && /^[[:space:]]*```mermaid[[:space:]]*$/ {
      inblk = 1; n++; line = NR; fname = sprintf("%s/%05d.mmd", out, base + n); next
    }
    inblk && /^[[:space:]]*```[[:space:]]*$/ {
      inblk = 0
      if (NR == line + 1) { printf "✗ %s:%d Mermaid 图为空\n", src, line; exit 1 }
      close(fname)
      printf "%05d\t%s:%d\n", base + n, src, line >> (out "/index.tsv")
      next
    }
    inblk { print > fname }
    END { if (inblk) { printf "✗ %s:%d Mermaid 围栏未闭合\n", src, line; exit 1 } }
  ' "$f"
  idx=$(wc -l <"$work/index.tsv")
done

total=$(wc -l <"$work/index.tsv")
echo ">> 校验 ${total} 个 Mermaid 图（${#files[@]} 个文件）"

set +e
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  result=$(docker run --rm -u "$(id -u):$(id -g)" -v "$work":/data \
    -v "$PWD/scripts/render-mermaid.mjs":/render-mermaid.mjs:ro --entrypoint sh "$MMDC_IMAGE" \
    -c 'node /render-mermaid.mjs "$(readlink -f "$(command -v mmdc)")" /data /puppeteer-config.json' 2>&1)
else
  result=$(WORK="$work" npx --yes -p "$MMDC_NPM" \
    -c 'node scripts/render-mermaid.mjs "$(readlink -f "$(command -v mmdc)")" "$WORK"' 2>&1)
fi
status=$?
set -e

if ((status != 0)); then
  failed=0
  while read -r line; do
    [[ "$line" == "FAIL "* ]] || continue
    failed=$((failed + 1))
    id=${line#FAIL }
    loc=$(awk -v id="$id" -F'\t' '$1 == id {print $2}' "$work/index.tsv")
    echo "✗ Mermaid 渲染失败：$loc" >&2
    sed -n '1,20s/^/    /p' "$work/$id.log" >&2
  done <<<"$result"
  ((failed > 0)) || printf '✗ Mermaid 渲染器执行失败（退出码 %d）\n%s\n' "$status" "$result" >&2
  exit 1
fi

echo "✓ Mermaid 校验通过（${total} 个图）"
