#!/usr/bin/env bash
# check-change-record.sh 的自测：在 ./tmp 下的临时 git 仓库中模拟各种提交场景（make test-scripts）。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/tmp"
WORK="$(mktemp -d "$ROOT/tmp/check-change-record-test.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

REPO="$WORK/repo"
mkdir -p "$REPO/scripts" "$REPO/docs/adr"
cp "$ROOT/scripts/check-change-record.sh" "$REPO/scripts/"

g() {
  git -C "$REPO" -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false "$@"
}

passed=0
failed=0

# expect <期望结果 pass|fail> <用例名> <命令...>
expect() {
  local want="$1" name="$2" got out
  shift 2
  if out=$("$@" 2>&1); then got=pass; else got=fail; fi
  if [[ "$got" == "$want" ]]; then
    passed=$((passed + 1))
    echo "  ✓ $name"
  else
    failed=$((failed + 1))
    echo "  ✗ $name（期望 $want，实际 $got）"
    sed 's/^/      /' <<<"$out"
  fi
}

staged() { (cd "$REPO" && env "$@" ./scripts/check-change-record.sh --staged); }
check() { (cd "$REPO" && ./scripts/check-change-record.sh "$@"); }

echo ">> check-change-record.sh 自测"
g init -q -b main
echo "# 0001" >"$REPO/docs/0001-init.md"
echo "v1" >"$REPO/code.txt"
g add -A && g commit -q -m "init"

echo "v2" >"$REPO/code.txt" && g add code.txt
expect fail "main 上只改代码、无上游：拒绝" staged
g reset -q

echo "补充" >>"$REPO/docs/0001-init.md" && g add docs
expect pass "只修改改动记录：放行" staged
g reset -q && g checkout -q -- docs

g checkout -q -b feat/x
echo "v2" >"$REPO/code.txt" && g add code.txt
expect fail "功能分支首次提交未新增记录：拒绝" staged
echo "# 0002" >"$REPO/docs/0002-feature.md" && g add docs
expect pass "暂存区新增记录：放行" staged
g commit -q -m "feat: 0002"

echo "v3" >"$REPO/code.txt" && g add code.txt
expect pass "同一分支的后续提交：放行" staged
g commit -q --amend --no-edit
echo "v4" >"$REPO/code.txt" && g add code.txt
expect pass "amend 之后再次修改：放行" staged
expect fail "基线分支不存在：拒绝" staged CHANGE_RECORD_BASE=no-such-branch
expect pass "显式指定基线：放行" staged CHANGE_RECORD_BASE=main
g commit -q -m "fix: follow-up"

g checkout -q main
g branch -q upstream-main main
g branch -q -u upstream-main main
echo "# 0003" >"$REPO/docs/0003-on-main.md" && echo "m2" >"$REPO/main.txt" && g add -A
g commit -q -m "feat: 0003 on main"
echo "m3" >"$REPO/main.txt" && g add main.txt
expect pass "main 上有上游且未推送的提交已新增记录：放行" staged
g reset -q && g checkout -q -- main.txt
g branch -q --unset-upstream main

expect pass "--range 区间内新增记录：放行" check --range main..feat/x
expect fail "--range 区间内无新增记录：拒绝" check --range feat/x~1..feat/x
expect fail "--range 缺少参数：拒绝" check --range
expect fail "未知参数：拒绝" check --unknown

expect pass "--names 命名合规：放行" check --names
echo "# dup" >"$REPO/docs/0003-duplicated.md"
expect fail "--names 编号重复：拒绝" check --names
rm "$REPO/docs/0003-duplicated.md"
echo "# bad" >"$REPO/docs/0004_Bad_Name.md"
expect fail "--names 命名不合规：拒绝" check --names
rm "$REPO/docs/0004_Bad_Name.md"
echo "# adr" >"$REPO/docs/adr/0001-Bad.md"
expect fail "--names ADR 命名不合规：拒绝" check --names
rm "$REPO/docs/adr/0001-Bad.md"

echo ">> 通过 $passed 项，失败 $failed 项"
[[ "$failed" -eq 0 ]]
