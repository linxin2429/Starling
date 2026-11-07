#!/usr/bin/env bash
# 改动记录检查（规则见 AGENTS.md §2.1）。
#   --names   检查 docs/ 下改动记录的命名与编号唯一性
#   --staged  提交钩子：本次提交必须新增一份改动记录（仅修改改动记录本身时除外）
#   --range A..B  CI：给定提交区间内必须新增至少一份改动记录
set -euo pipefail

cd "$(dirname "$0")/.."

readonly NAME_RE='^docs/[0-9]{4}-[a-z0-9]+(-[a-z0-9]+)*\.md$'
readonly ADR_RE='^docs/adr/[0-9]{4}-[a-z0-9]+(-[a-z0-9]+)*\.md$'
readonly RECORD_RE='^docs/[0-9]{4}-'

fail() {
  echo "✗ $*" >&2
  exit 1
}

check_names() {
  local f dup
  shopt -s nullglob
  for f in docs/[0-9]*.md; do
    [[ "$f" =~ $NAME_RE ]] || fail "改动记录命名不符合 NNNN-kebab-case.md：$f"
  done
  dup=$(ls docs/[0-9][0-9][0-9][0-9]-*.md 2>/dev/null | xargs -r -n1 basename | cut -c1-4 | sort | uniq -d)
  [[ -z "$dup" ]] || fail "改动记录编号重复：$dup"
  for f in docs/adr/*.md; do
    [[ "$(basename "$f")" == "README.md" ]] && continue
    [[ "$f" =~ $ADR_RE ]] || fail "ADR 命名不符合 NNNN-kebab-case.md：$f"
  done
  dup=$(ls docs/adr/[0-9][0-9][0-9][0-9]-*.md 2>/dev/null | xargs -r -n1 basename | cut -c1-4 | sort | uniq -d)
  [[ -z "$dup" ]] || fail "ADR 编号重复：$dup"
  echo "✓ 改动记录与 ADR 的命名、编号检查通过"
}

# 读取 name-status 列表，判断是否新增了改动记录
require_new_record() {
  local changes="$1" added others
  added=$(awk '$1 ~ /^A/ {print $2}' <<<"$changes" | grep -E "$RECORD_RE" || true)
  others=$(awk '{print $NF}' <<<"$changes" | grep -Ev "$RECORD_RE" || true)
  if [[ -z "$others" ]]; then
    return 0
  fi
  [[ -n "$added" ]] || fail "本次改动未新增改动记录：请执行 make next-change-id，并在 docs/ 下新建 NNNN-xxx.md（见 AGENTS.md §2.1）"
  echo "✓ 已新增改动记录：$(tr '\n' ' ' <<<"$added")"
}

case "${1:-}" in
  --names)
    check_names
    ;;
  --staged)
    require_new_record "$(git diff --cached --name-status)"
    ;;
  --range)
    [[ -n "${2:-}" ]] || fail "用法：$0 --range <base>..<head>"
    require_new_record "$(git diff --name-status "$2")"
    ;;
  *)
    fail "用法：$0 --names | --staged | --range <base>..<head>"
    ;;
esac
