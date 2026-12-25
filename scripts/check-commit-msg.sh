#!/usr/bin/env bash
# 校验一条提交信息（规则见 docs/standards/git-workflow.md §4）。
#   用法：scripts/check-commit-msg.sh [--header-only] <提交信息文件>
#   --header-only  只校验 header，用于正文由机器人生成的提交
# 通用格式由 commitlint 按 .commitlint.yaml 检查；本脚本补充 header 字符范围、正文结构与脚注。
# commitlint 来自 make tools（或 make lint-commits 单独编译）的 .cache/tools/bin。
set -euo pipefail

fail() {
  echo "✗ $*" >&2
  exit 1
}

header_only=false
if [[ "${1:-}" == "--header-only" ]]; then
  header_only=true
  shift
fi
[[ $# -eq 1 ]] || fail "用法：$0 [--header-only] <提交信息文件>"

# 与 git 保存提交信息时的处理一致：去掉 git commit -v 附带的 diff、注释行和首尾空行
msg=$(sed '/^. -\{24\} >8 -\{24\}$/,$d' "$1" | git stripspace --strip-comments)

cd "$(dirname "$0")/.."
commitlint=.cache/tools/bin/commitlint
[[ -x "$commitlint" ]] || fail "未找到 $commitlint，请先执行 make tools"

[[ -n "$msg" ]] || fail "提交信息为空"
header=${msg%%$'\n'*}

# git 生成的合并提交，以及合并前会被 squash 的 fixup 类提交不校验
if [[ "$header" =~ ^(Merge\ (branch|remote-tracking\ branch|tag|commit)\ \'|(fixup|squash|amend)!\ ) ]]; then
  exit 0
fi

errors=()

# 输出正文中「名称：」一节的内容，到下一节或脚注为止
section() {
  LC_ALL=C awk -v name="$1：" '
    index($0, name) == 1 { on = 1; print substr($0, length(name) + 1); next }
    /^(背景|改动|影响|验证)：/ || /^(BREAKING CHANGE|[A-Za-z][A-Za-z-]*): / { on = 0 }
    on
  ' <<<"$msg"
}

if LC_ALL=C grep -q '[^ -~]' <<<"$header"; then
  errors+=("header 只能使用英文（ASCII 字符），中文说明写在正文")
fi

if $header_only; then
  lint_input=$header
else
  lint_input=$msg
  for name in 背景 验证; do
    grep -q '[^[:space:]]' <<<"$(section "$name")" || errors+=("正文缺少「${name}：」一节，或内容为空")
  done
  grep -Eq '^- +[^ ]' <<<"$(section 改动)" || errors+=("正文缺少「改动：」一节，或没有以「- 」开头逐条列出改动")
  grep -Eq '^Refs: .*docs/[0-9]{4}-[a-z0-9-]+\.md' <<<"$msg" || errors+=("脚注缺少改动记录，例如 Refs: docs/0012-add-ota-jobs.md")

  breaking_header=false breaking_footer=false
  [[ "$header" =~ ^[^:]*!: ]] && breaking_header=true
  grep -q '^BREAKING CHANGE: ' <<<"$msg" && breaking_footer=true
  [[ $breaking_header == "$breaking_footer" ]] || errors+=("破坏性变更必须同时在 header 写 ! 并在脚注写 BREAKING CHANGE:")
fi

if ! out=$("$commitlint" lint <<<"$lint_input" 2>&1); then
  errors+=("$out")
fi

if ((${#errors[@]} > 0)); then
  printf '✗ %s\n' "${errors[@]}" >&2
  echo "提交信息的格式与示例见 docs/standards/git-workflow.md 第 4 节" >&2
  exit 1
fi
