#!/usr/bin/env bash
# next-change-id.sh 的自测：在 ./tmp 下的临时 git 仓库中模拟并行分支与 worktree（make test-scripts）。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/tmp"
WORK="$(mktemp -d "$ROOT/tmp/next-change-id-test.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

REPO="$WORK/repo"
mkdir -p "$REPO/scripts" "$REPO/docs"
cp "$ROOT/scripts/next-change-id.sh" "$REPO/scripts/"

g() {
  git -C "$REPO" -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false "$@"
}

# expect <期望编号> <用例名> [检出目录]
expect() {
  local want="$1" name="$2" dir="${3:-$REPO}" got
  got=$("$dir/scripts/next-change-id.sh")
  if [[ "$got" != "$want" ]]; then
    echo "  ✗ $name（期望 $want，实际 $got）"
    exit 1
  fi
  echo "  ✓ $name"
}

echo ">> next-change-id.sh 自测"
g init -q -b main
g add scripts && g commit -q -m "init"
expect 0001 "没有改动记录"

echo "# 0007" >"$REPO/docs/0007-first.md"
expect 0008 "当前检出中未提交的记录"
g add docs && g commit -q -m "0007"

g checkout -q -b feat/committed
echo "# 0008" >"$REPO/docs/0008-second.md"
g add docs && g commit -q -m "0008"
g checkout -q main
expect 0009 "没有检出的本地分支"

g worktree add -q --detach "$REPO/.worktree/task"
echo "# 0011" >"$REPO/.worktree/task/docs/0011-third.md"
expect 0012 "其他 worktree 中未提交的记录"
expect 0012 "在 worktree 中执行" "$REPO/.worktree/task"
