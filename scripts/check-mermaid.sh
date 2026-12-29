#!/usr/bin/env bash
# Mermaid 渲染校验：渲染仓库中所有 Markdown 的 Mermaid 代码块，任一失败即退出非零。
# mermaid 与 Chromium 来自 mermaid-cli：优先使用 Docker 镜像（可复现、无需本机 Chromium），无 Docker 时使用 npx。
set -euo pipefail

cd "$(dirname "$0")/.."

readonly MMDC_IMAGE="minlag/mermaid-cli:12.0.1"
# 镜像内的 npm 包版本为 12.0.0，npm 上没有 12.0.1
readonly MMDC_NPM="@mermaid-js/mermaid-cli@12.0.0"

mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/check-mermaid.XXXXXX")
trap 'rm -rf "$work"' EXIT
if [[ ${1:-} == --incremental ]]; then
  cp scripts/{check-mermaid.sh,render-mermaid.mjs} "$work/"
fi

# 只有 grep 返回 1 表示没有匹配。枚举失败时不能用部分结果通过检查。
{ grep -rlZE '^\s*```mermaid' --include='*.md' . \
  --exclude-dir=node_modules --exclude-dir=.git --exclude-dir=.cache \
  --exclude-dir=gen --exclude-dir=third_party --exclude-dir=bin \
  --exclude-dir=.worktree --exclude-dir=tmp --exclude-dir=.claude || [[ $? == 1 ]]; } | sort -z >"$work/files"
if [[ ! -s $work/files ]]; then
  echo "✓ 未发现 Mermaid 图"
  exit 0
fi
files=()
while IFS= read -r -d '' file; do files+=("$file"); done <"$work/files"

# 一次提取所有图，跨文件时不能让下一个文件的围栏闭合前一个文件的图。
: >"$work/index.tsv"
awk -v out="$work" '
    FNR == 1 && inblk { exit 1 }
    !inblk && /^[[:space:]]*```mermaid[[:space:]]*$/ {
      src = FILENAME; sub(/^\.\//, "", src)
      inblk = 1; n++; line = FNR; fname = sprintf("%s/%05d.mmd", out, n); next
    }
    inblk && /^[[:space:]]*```[[:space:]]*$/ {
      inblk = 0
      if (FNR == line + 1) { printf "✗ %s:%d Mermaid 图为空\n", src, line; exit 1 }
      close(fname)
      printf "%05d\t%s:%d\n", n, src, line >> (out "/index.tsv")
      next
    }
    inblk { print > fname }
    END { if (inblk) { printf "✗ %s:%d Mermaid 围栏未闭合\n", src, line; exit 1 } }
  ' "${files[@]}"

total=$(wc -l <"$work/index.tsv")
echo ">> 校验 ${total} 个 Mermaid 图（${#files[@]} 个文件）"

status=0
data=$work
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  image=$MMDC_IMAGE
  renderer="$PWD/scripts/render-mermaid.mjs"
  runner=(docker)
  # 镜像未安装时让原命令拉取并全检。命中本地镜像则按实际 ID 运行，避免标签漂移。
  if [[ ${1:-} == --incremental ]] && id=$(docker image inspect --format '{{.Id}}' "$image"); then
    image=${id:?无法确定 Mermaid 镜像 ID}
    data="$work/pending"
    renderer="$work/render-mermaid.mjs"
    runner=(node scripts/docs-cache.mjs mermaid "$work" "$image" docker)
  fi
  result=$("${runner[@]}" run --rm -u "$(id -u):$(id -g)" -v "$data":/data \
    -v "$renderer":/render-mermaid.mjs:ro --entrypoint sh "$image" \
    -c 'node /render-mermaid.mjs "$(readlink -f "$(command -v mmdc)")" /data /puppeteer-config.json' 2>&1) || status=$?
  if ((status == 0)) && [[ ${runner[0]} == node ]]; then echo "$result"; fi
else
  result=$(WORK="$work" npx --yes -p "$MMDC_NPM" \
    -c 'node scripts/render-mermaid.mjs "$(readlink -f "$(command -v mmdc)")" "$WORK"' 2>&1) || status=$?
fi

if ((status != 0)); then
  failed=0
  while read -r line; do
    [[ "$line" == "FAIL "* ]] || continue
    failed=$((failed + 1))
    id=${line#FAIL }
    loc=$(awk -v id="$id" -F'\t' '$1 == id {print $2}' "$work/index.tsv")
    echo "✗ Mermaid 渲染失败：$loc" >&2
    sed -n '1,20s/^/    /p' "$data/$id.log" >&2
  done <<<"$result"
  ((failed > 0)) || printf '✗ Mermaid 渲染器执行失败（退出码 %d）\n%s\n' "$status" "$result" >&2
  exit 1
fi

echo "✓ Mermaid 校验通过（${total} 个图）"
