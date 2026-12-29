#!/usr/bin/env bash
# check-mermaid.sh 的自测：以替身代替 docker、npx 与渲染器，验证代码块提取和错误定位，不启动浏览器。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/check-mermaid-test.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkdir -p "$work"/{scripts,bin}
cp scripts/{check-mermaid.sh,render-mermaid.mjs,docs-cache.mjs} "$work/scripts/"
cd "$work"
export PATH="$work/bin:$PATH" TRACE="$work/trace"

cat >bin/docker <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ $1 == info ]]; then [[ $MODE != npx ]]; exit; fi
if [[ $1 == image ]]; then
  if [[ -f next-check ]]; then mv next-check scripts/check-mermaid.sh; fi
  echo "${IMAGE_ID:-sha256:local}"
  exit
fi
while [[ $1 != -v ]]; do shift; done
render docker "${2%:/data}"
EOF
cat >bin/npx <<'EOF'
#!/usr/bin/env bash
render npx "$WORK"
EOF
# 渲染器替身：记录调用方式与收到的图，内容为 bad 的图报告失败
cat >bin/render <<'EOF'
#!/usr/bin/env bash
set -eu
cd "$2"
{ echo "$1"; cat ./*.mmd; } >"$TRACE"
if [[ $MODE == crash ]]; then echo '浏览器启动失败'; exit 1; fi
status=0
for f in *.mmd; do
  if grep -qx bad "$f"; then
    echo '语法错误' >"${f%.mmd}.log"; echo "FAIL ${f%.mmd}"; status=1
  fi
done
exit $status
EOF
chmod +x bin/*

fail() {
  echo "✗ $*" >&2
  exit 1
}

# check <用例名> <模式> <期望结果 pass|fail> <期望输出片段> <期望渲染器收到的内容>
check() {
  local name=$1 mode=$2 want=$3 expected=$4 trace=$5 got output
  : >"$TRACE"
  if output=$(MODE="$mode" scripts/check-mermaid.sh "${@:6}" 2>&1); then got=pass; else got=fail; fi
  [[ $got == "$want" ]] || fail "$name：期望 $want，实际 $got：$output"
  [[ $output == *"$expected"* ]] || fail "$name：输出缺少「$expected」：$output"
  [[ $(cat "$TRACE") == "$trace" ]] || fail "$name：渲染器收到的内容不符：$(cat "$TRACE")"
  [[ -z $(find tmp -mindepth 1 -print -quit) ]] || fail "$name：临时文件未清理"
  echo "  ✓ $name"
}

check '没有图时无需渲染' docker pass '未发现 Mermaid 图' '' --incremental
cat >a.md <<'EOF'
```mermaid
graph A
```

  ```mermaid
graph B
  ```
EOF
printf '%s\n' '# C' '' '```mermaid' 'graph C' '```' >b.md
check 'Docker 渲染全部文件的图' docker pass '通过（3 个图）' $'docker\ngraph A\ngraph B\ngraph C'
check '无 Docker 时使用 npx' npx pass '通过（3 个图）' $'npx\ngraph A\ngraph B\ngraph C'
check '渲染器异常时输出原因' crash fail '浏览器启动失败' $'docker\ngraph A\ngraph B\ngraph C'

check '增量首次渲染' docker pass '校验 3' $'docker\ngraph A\ngraph B\ngraph C' --incremental
check '全部命中无需浏览器' docker pass '复用 3' '' --incremental
check '完整检查不复用' docker pass '通过（3 个图）' $'docker\ngraph A\ngraph B\ngraph C'
check '本地浏览器环境未知时全检' npx pass '通过（3 个图）' $'npx\ngraph A\ngraph B\ngraph C' --incremental
IMAGE_ID=sha256:second check '镜像变化' docker pass '校验 3' $'docker\ngraph A\ngraph B\ngraph C' --incremental
echo '// 修改渲染器' >>scripts/render-mermaid.mjs
IMAGE_ID=sha256:second check '渲染脚本变化' docker pass '校验 3' $'docker\ngraph A\ngraph B\ngraph C' --incremental
check '恢复镜像' docker pass '校验 3' $'docker\ngraph A\ngraph B\ngraph C' --incremental
cp scripts/check-mermaid.sh next-check
echo '# 新版检查脚本' >>next-check
IMAGE_ID=sha256:third check '检查时替换脚本' docker pass '校验 3' $'docker\ngraph A\ngraph B\ngraph C' --incremental
IMAGE_ID=sha256:third check '新脚本不能复用旧检查' docker pass '校验 3' $'docker\ngraph A\ngraph B\ngraph C' --incremental
check '切回原镜像' docker pass '校验 3' $'docker\ngraph A\ngraph B\ngraph C' --incremental

printf '%s\n' '# C' '' '```mermaid' 'bad' '```' >b.md
check '错误定位到文件与行号' docker fail $'b.md:3\n    语法错误' $'docker\ngraph A\ngraph B\nbad'
check '只渲染新图并保留原位置' docker fail $'b.md:3\n    语法错误' $'docker\nbad' --incremental
check '失败不缓存' docker fail $'b.md:3\n    语法错误' $'docker\nbad' --incremental
printf '%s\n' '```mermaid' '```' >b.md
check '拒绝空图' docker fail 'b.md:1 Mermaid 图为空' ''
check '增量拒绝空图' docker fail 'b.md:1 Mermaid 图为空' '' --incremental
printf '%s\n' '```mermaid' 'graph C' >b.md
check '拒绝未闭合的围栏' docker fail 'b.md:1 Mermaid 围栏未闭合' ''
check '增量拒绝未闭合的围栏' docker fail 'b.md:1 Mermaid 围栏未闭合' '' --incremental
printf '%s\n' '```' '```mermaid' 'graph D' '```' >c.md
check '不能跨文件闭合围栏' docker fail 'b.md:1 Mermaid 围栏未闭合' '' --incremental

git init -q -b main
git add -f -- scripts a.md
git -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false commit -qm fixture
git worktree add -q --detach .worktree/linked
rm b.md c.md
check '同仓库首次检查' docker pass '校验 2' $'docker\ngraph A\ngraph B' --incremental
(
  cd .worktree/linked
  check '关联工作树复用已渲染的图' docker pass '复用 2' '' --incremental
  check '关联工作树全检仍渲染' docker pass '通过（2 个图）' $'docker\ngraph A\ngraph B'
)
