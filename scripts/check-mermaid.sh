#!/usr/bin/env bash
# Mermaid 渲染校验：用 mermaid-cli 渲染仓库中所有 Markdown 的 Mermaid 代码块，任一失败即退出非零。
# 优先使用 Docker 镜像（可复现、无需本机 Chromium）；无 Docker 时回退到 npx。
set -euo pipefail

cd "$(dirname "$0")/.."

readonly MMDC_IMAGE="minlag/mermaid-cli:12.0.1"
readonly MMDC_NPM="@mermaid-js/mermaid-cli@12.0.1"

# 收集包含行首 ```mermaid 围栏的 Markdown 文件
mapfile -t files < <(grep -rlE '^\s*```mermaid' --include='*.md' . \
  --exclude-dir=node_modules --exclude-dir=.git --exclude-dir=.cache \
  --exclude-dir=gen --exclude-dir=third_party --exclude-dir=bin \
  --exclude-dir=.worktree --exclude-dir=tmp --exclude-dir=.claude | sed 's|^\./||' | sort)

if ((${#files[@]} == 0)); then
  echo "✓ 未发现 Mermaid 图"
  exit 0
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# 逐个提取 Mermaid 代码块为独立 .mmd 文件，记录来源以便定位
idx=0
: >"$work/index.tsv"
for f in "${files[@]}"; do
  awk -v out="$work" -v src="$f" -v base="$idx" '
    /^[[:space:]]*```mermaid[[:space:]]*$/ { inblk = 1; n++; line = NR; fname = sprintf("%s/%05d.mmd", out, base + n); next }
    inblk && /^[[:space:]]*```[[:space:]]*$/ { inblk = 0; printf "%05d\t%s:%d\n", base + n, src, line >> (out "/index.tsv"); next }
    inblk { print > fname }
  ' "$f"
  idx=$(wc -l <"$work/index.tsv")
done

total=$(wc -l <"$work/index.tsv")
echo ">> 校验 ${total} 个 Mermaid 图（${#files[@]} 个文件）"

render_script='
fails=0
for f in /data/*.mmd; do
  if ! mmdc -p /puppeteer-config.json -q -i "$f" -o "${f%.mmd}.svg" >"${f%.mmd}.log" 2>&1; then
    echo "FAIL $(basename "$f" .mmd)"; fails=$((fails+1))
  fi
done
exit $fails
'

set +e
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  result=$(docker run --rm -u "$(id -u):$(id -g)" -v "$work":/data --entrypoint sh "$MMDC_IMAGE" -c "$render_script" 2>&1)
  status=$?
else
  result=""
  status=0
  for m in "$work"/*.mmd; do
    if ! npx --yes "$MMDC_NPM" -q -i "$m" -o "${m%.mmd}.svg" >"${m%.mmd}.log" 2>&1; then
      result+="FAIL $(basename "$m" .mmd)"$'\n'
      status=1
    fi
  done
fi
set -e

if ((status != 0)); then
  while read -r line; do
    [[ "$line" == FAIL* ]] || continue
    id=${line#FAIL }
    loc=$(awk -v id="$id" -F'\t' '$1 == id {print $2}' "$work/index.tsv")
    echo "✗ Mermaid 渲染失败：$loc" >&2
    sed 's/^/    /' "$work/$id.log" | head -20 >&2
  done <<<"$result"
  exit 1
fi

echo "✓ Mermaid 校验通过（${total} 个图）"
