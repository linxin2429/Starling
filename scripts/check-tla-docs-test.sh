#!/usr/bin/env bash
# 用独立仓库覆盖提交前、本地分支和 CI 对比基线的行为。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/tmp"
work=$(mktemp -d "$ROOT/tmp/tla-docs.XXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
git init -q -b main

commit_fixture() {
  git add .
  git -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false commit -qm fixture
}

expect() {
  local out code=0
  out=$(node "$ROOT/scripts/check-tla-docs.mjs" "${4:-main}" 2>&1) || code=$?
  if [[ $code != "$1" || "$out" != *"$2"* ]]; then
    echo "✗ $3（期望退出 $1 并包含「$2」，实际 $code）"
    echo "$out"
    exit 1
  fi
  echo "  ✓ $3"
}

echo ">> TLA+ 设计与审查依据自测"
dir=docs/design/tla/demo
mkdir -p "$dir"
doc=docs/design/new.md
record=docs/0002-update.md
link='- 模型：[加锁](tla/demo/M.tla)'
reason='- TLA+ 范围（demo）：减少一个写者，另有双写者场景覆盖。'
review='- TLA+ 独立审查（demo）：通过，审查代理核对了并发覆盖。'
echo '# 旧设计' >docs/design/legacy.md
printf '%s\n' "$reason" "$review" >docs/0001-old.md
echo 'Spec == Init' >"$dir/M.tla"
printf 'CONSTANT N = 3\nINVARIANTS TypeOK Safe\nPROPERTIES Live\n' >"$dir/M.cfg"
echo 'PROPERTY Live' >"$dir/M.violation.cfg"
commit_fixture
git checkout -qb topic
expect 0 "检查通过" "历史设计不强制补写"
echo '# 新设计' >"$doc"
expect 1 "new.md" "未跟踪的新设计没有建模说明"
printf '### 6.1 TLA+ 模型\n\n<!-- %s -->\n~~~md\n%s\n~~~\n' "$link" "$link" >"$doc"
expect 1 "new.md" "注释和代码示例不算模型链接"
printf '### 6.1 TLA+ 模型\n\n- 不建模：{理由}\n' >"$doc"
expect 1 "new.md" "占位符不算理由"
printf '### 6.1 TLA+ 模型\n\n- 不建模：具体理由\n' >"$doc"
expect 1 "new.md" "不能照抄提示语"
printf '### 6.1 TLA+ 模型\n\n- 不建模：`{理由}`\n' >"$doc"
expect 1 "new.md" "行内代码中的占位符不算理由"
printf '### 6.1 TLA+ 模型\n\n- 不建模：只展示已有查询结果。\n' >"$doc"
expect 0 "检查通过" "说明不建模理由"
printf '### 6.1 TLA+ 模型\n\n- 模型：[缺失](tla/demo/Missing.tla)\n' >"$doc"
git add "$doc"
expect 1 "Missing.tla" "暂存的新设计引用了不存在的模型"
printf '### 6.1 TLA+ 模型\n\n%s\n' "$link" >"$doc"
commit_fixture
expect 0 "检查通过" "已提交的设计链接到本地模型"
echo '# 新设计' >"$doc"
expect 1 "new.md" "已建模的设计不能直接删除说明" HEAD
git restore --worktree "$doc"
printf 'CONSTANT N = 3\nINVARIANTS TypeOK Safe\n' >"$dir/M.cfg"
unlink "$dir/M.violation.cfg"
commit_fixture
expect 1 "demo" "性质与反例一起删除，旧记录不能复用"
echo "$reason" >"$record"
expect 1 "独立审查" "只有理由"
echo "$review" >"$record"
expect 1 "范围" "只有审查"
printf '%s\n' '- TLA+ 范围（demo）：变更理由、影响和保留的验证' '- TLA+ 独立审查（demo）：通过，审查者及结论依据' >"$record"
expect 1 "独立审查" "照抄说明不算审查记录"
printf '%s\n%s\n' "$reason" "$review" >"$record"
expect 0 "检查通过" "新增记录说明原因及独立审查结论"
unlink "$record"
git restore --source=main --staged --worktree "$dir"
printf 'CONSTANT N = 2\nINVARIANTS TypeOK Safe\nPROPERTIES Live\n' >"$dir/M.cfg"
expect 1 "demo" "仅缩小常量取值也要审查"
git restore --source=main --worktree "$dir/M.cfg"
echo 'Spec == Init /\ Limit' >"$dir/M.tla"
expect 1 "demo" "额外约束可能缩小探索范围"
git restore --source=main --worktree "$dir/M.tla"
echo '  Spec == Init' >"$dir/M.tla"
expect 1 "demo" "缩进可能改变 TLA+ 的逻辑分组"
git restore --source=main --worktree "$dir/M.tla"
echo '\* 说明范围' >>"$dir/M.tla"
expect 0 "检查通过" "普通注释不改变范围"
unlink "$dir/M.violation.cfg"
expect 1 "demo" "仅删反例也要审查"
expect 1 "基线" "基线不存在时不能静默跳过" no-such-base
