#!/usr/bin/env bash
# 逐个校验提交区间内的提交信息（check-commit-msg.sh，规则见 docs/standards/git-workflow.md §4）。
#   用法：scripts/check-commits.sh <base>..<head>   例如 origin/main..HEAD
# 合并提交不参与校验。
# Dependabot（作者 dependabot[bot]）的提交只校验 header：其正文是自动生成的升级明细与链接，
# 不含本仓库要求的正文结构，且无法通过追加提交修正。
set -euo pipefail

cd "$(dirname "$0")/.."

fail() {
  echo "✗ $*" >&2
  exit 1
}

[[ $# -eq 1 && "$1" == *..* ]] || fail "用法：$0 <base>..<head>"

commits=$(git rev-list --no-merges --reverse "$1")
if [[ -z "$commits" ]]; then
  echo "✓ 区间 $1 内没有需要校验的提交"
  exit 0
fi

total=0
failed=0
for c in $commits; do
  total=$((total + 1))
  opts=()
  [[ "$(git log -1 --format=%an "$c")" == "dependabot[bot]" ]] && opts+=(--header-only)
  if ! out=$(./scripts/check-commit-msg.sh "${opts[@]}" <(git log -1 --format=%B "$c") 2>&1); then
    echo "✗ $(git log -1 --format='%h %s' "$c")" >&2
    printf '    %s\n' "${out//$'\n'/$'\n'    }" >&2
    failed=$((failed + 1))
  fi
done

((failed == 0)) || fail "${failed} 个提交的提交信息不符合规范"
echo "✓ ${total} 个提交的提交信息校验通过"
