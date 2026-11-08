#!/usr/bin/env bash
# 改动记录检查（规则见 AGENTS.md §2.1）。
#   --names   检查 docs/ 下改动记录的命名与编号唯一性
#   --staged  提交钩子：本次提交必须新增一份改动记录（仅修改改动记录本身时除外）；
#             当前分支相对基线（merge-base）已提交过新增的改动记录时放行，
#             覆盖 git commit --amend 与同一任务在同一分支上的后续提交。
#             基线分支取环境变量 CHANGE_RECORD_BASE，默认 main；当前就在基线分支上时改用其上游分支（如有）。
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

# 从 name-status 列表中取出新增的改动记录
added_records() {
  awk '$1 ~ /^A/ {print $2}' <<<"$1" | grep -E "$RECORD_RE" || true
}

# 从 name-status 列表中取出改动记录以外的文件
other_files() {
  awk '{print $NF}' <<<"$1" | grep -Ev "$RECORD_RE" || true
}

# 读取 name-status 列表，判断是否新增了改动记录
require_new_record() {
  local changes="$1" added
  [[ -n "$(other_files "$changes")" ]] || return 0
  added=$(added_records "$changes")
  [[ -n "$added" ]] || fail "本次改动未新增改动记录：请执行 make next-change-id，并在 docs/ 下新建 NNNN-xxx.md（见 AGENTS.md §2.1）"
  echo "✓ 已新增改动记录：$(tr '\n' ' ' <<<"$added")"
}

# 输出当前分支相对基线的分叉点；无法确定（无提交、无基线、就在基线上且无上游）时输出空
branch_base() {
  local base="${CHANGE_RECORD_BASE:-main}" current upstream mb
  git rev-parse -q --verify HEAD >/dev/null || return 0
  current=$(git symbolic-ref -q --short HEAD || true)
  if [[ "$current" == "$base" ]]; then
    # 直接在基线分支上提交：以上游为基线（未推送的提交视为本分支的提交）
    upstream=$(git rev-parse -q --abbrev-ref --symbolic-full-name '@{upstream}' 2>/dev/null || true)
    [[ -n "$upstream" ]] || return 0
    base="$upstream"
  fi
  git rev-parse -q --verify "$base^{commit}" >/dev/null || return 0
  mb=$(git merge-base HEAD "$base" 2>/dev/null || true)
  [[ -n "$mb" && "$mb" != "$(git rev-parse HEAD)" ]] || return 0
  echo "$mb"
}

# 提交钩子：暂存区新增了改动记录，或当前分支已提交过新增的改动记录（amend / 同一任务的后续提交）时放行
check_staged() {
  local staged mb added
  staged=$(git diff --cached --name-status)
  [[ -n "$(other_files "$staged")" ]] || return 0
  if [[ -n "$(added_records "$staged")" ]]; then
    require_new_record "$staged"
    return 0
  fi
  mb=$(branch_base)
  if [[ -n "$mb" ]]; then
    added=$(added_records "$(git diff --name-status "$mb" HEAD)")
    if [[ -n "$added" ]]; then
      echo "✓ 当前分支已新增改动记录：$(tr '\n' ' ' <<<"$added")（本次为 amend 或同一任务的后续提交）"
      return 0
    fi
  fi
  require_new_record "$staged"
}

case "${1:-}" in
  --names)
    check_names
    ;;
  --staged)
    check_staged
    ;;
  --range)
    [[ -n "${2:-}" ]] || fail "用法：$0 --range <base>..<head>"
    require_new_record "$(git diff --name-status "$2")"
    ;;
  *)
    fail "用法：$0 --names | --staged | --range <base>..<head>"
    ;;
esac
