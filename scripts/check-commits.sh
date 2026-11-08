#!/usr/bin/env bash
# 逐个校验提交区间内的提交信息（commitlint，规则见 .commitlint.yaml 与 docs/standards/git-workflow.md §4）。
#   用法：scripts/check-commits.sh <base>..<head>   例如 origin/main..HEAD
# 合并提交不参与校验；commitlint 来自 make tools（或 make lint-commits 单独编译）的 .cache/tools/bin。
# Dependabot（作者 dependabot[bot]）的提交只校验 header：其正文是自动生成的升级明细与链接，
# 分组升级时首行常超过 body-max-line-length，且无法通过追加提交修正。
set -euo pipefail

cd "$(dirname "$0")/.."

fail() {
  echo "✗ $*" >&2
  exit 1
}

[[ $# -eq 1 && "$1" == *..* ]] || fail "用法：$0 <base>..<head>"
commitlint=.cache/tools/bin/commitlint
[[ -x "$commitlint" ]] || fail "未找到 $commitlint，请先执行 make tools"

mapfile -t commits < <(git rev-list --no-merges --reverse "$1")
if ((${#commits[@]} == 0)); then
  echo "✓ 区间 $1 内没有需要校验的提交"
  exit 0
fi

mkdir -p .cache
msg=$(mktemp "$PWD/.cache/commit-msg.XXXXXX")
trap 'rm -f "$msg"' EXIT

failed=0
for c in "${commits[@]}"; do
  if [[ "$(git log -1 --format=%an "$c")" == "dependabot[bot]" ]]; then
    git log -1 --format=%s "$c" >"$msg"
  else
    git log -1 --format=%B "$c" >"$msg"
  fi
  # commitlint 会优先读取管道 stdin，必须重定向到 /dev/null
  if ! out=$("$commitlint" lint --message "$msg" </dev/null 2>&1); then
    echo "✗ $(git log -1 --format='%h %s' "$c")" >&2
    printf '    %s\n' "${out//$'\n'/$'\n'    }" >&2
    failed=$((failed + 1))
  fi
done

((failed == 0)) || fail "${failed} 个提交的提交信息不符合规范"
echo "✓ ${#commits[@]} 个提交的提交信息校验通过"
