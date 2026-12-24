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

mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/check-mermaid.XXXXXX")
trap 'rm -rf "$work"' EXIT

# 逐个提取 Mermaid 代码块为独立 .mmd 文件，记录来源以便定位
idx=0
: >"$work/index.tsv"
for f in "${files[@]}"; do
  awk -v out="$work" -v src="$f" -v base="$idx" '
    !inblk && /^[[:space:]]*```mermaid[[:space:]]*$/ {
      inblk = 1; n++; line = NR
      fname = sprintf("%s/%05d.mmd", out, base + n)
      print "```mermaid" >> (out "/batch.md")
      next
    }
    inblk && /^[[:space:]]*```[[:space:]]*$/ {
      inblk = 0
      if (NR == line + 1) { printf "%s:%d Mermaid 图为空\n", src, line; exit 1 }
      close(fname)
      print "```" >> (out "/batch.md")
      printf "%05d\t%s:%d\n", base + n, src, line >> (out "/index.tsv")
      next
    }
    inblk {
      # CLI 的 Markdown 模式还接受以三个冒号等结尾的行。遇到可能截断源码的内容时保留单图模式。
      if (/[`:][`:][`:][[:space:]]*$/) print "" > (out "/individual")
      print > fname
      print >> (out "/batch.md")
    }
    END { if (inblk) { printf "%s:%d Mermaid 围栏未闭合\n", src, line; exit 1 } }
  ' "$f"
  idx=$(wc -l <"$work/index.tsv")
done

total=$(wc -l <"$work/index.tsv")
echo ">> 校验 ${total} 个 Mermaid 图（${#files[@]} 个文件）"

# 同一浏览器逐图创建页面。仅当每张图都有非空输出时才接受批量结果。
render_script='
set -- *.mmd
if [ ! -f individual ] && mmdc -p /puppeteer-config.json -q -j 2 -i batch.md -o batch.svg >batch.log 2>&1; then
  i=1
  while [ "$i" -le "$#" ] && [ -s "batch-$i.svg" ]; do i=$((i+1)); done
  if [ "$i" -gt "$#" ]; then exit 0; fi
fi

fails=0
for f do
  if ! mmdc -p /puppeteer-config.json -q -i "$f" -o "${f%.mmd}.svg" >"${f%.mmd}.log" 2>&1 || [ ! -s "${f%.mmd}.svg" ]; then
    echo "FAIL ${f%.mmd}"; fails=1
  fi
done
exit $fails
'

set +e
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  result=$(docker run --rm -u "$(id -u):$(id -g)" -v "$work":/data -w /data --entrypoint sh "$MMDC_IMAGE" -c "$render_script" 2>&1)
  status=$?
else
  result=""
  status=0
  for m in "$work"/*.mmd; do
    if ! npx --yes "$MMDC_NPM" -q -i "$m" -o "${m%.mmd}.svg" >"${m%.mmd}.log" 2>&1 || [[ ! -s ${m%.mmd}.svg ]]; then
      result+="FAIL $(basename "$m" .mmd)"$'\n'
      status=1
    fi
  done
fi
set -e

if ((status != 0)); then
  if [[ $result != *"FAIL "* ]]; then
    printf '✗ Mermaid 渲染器执行失败（退出码 %d）\n%s\n' "$status" "$result" >&2
    exit 1
  fi
  while read -r line; do
    [[ "$line" == FAIL* ]] || continue
    id=${line#FAIL }
    loc=$(awk -v id="$id" -F'\t' '$1 == id {print $2}' "$work/index.tsv")
    echo "✗ Mermaid 渲染失败：$loc" >&2
    sed -n '1,20s/^/    /p' "$work/$id.log" >&2
  done <<<"$result"
  exit 1
fi

echo "✓ Mermaid 校验通过（${total} 个图）"
