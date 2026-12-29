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
  out=$(node "$ROOT/scripts/check-tla-docs.mjs" "${4:-main}" "${5:-}" 2>&1) || code=$?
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
printf '%s\n' '\* 预期反例：Live' 'PROPERTY Live' >"$dir/M.violation.cfg"
commit_fixture
git checkout -qb topic
expect 0 "检查通过" "历史设计不强制补写"
echo '新增带重试的异步写入' >>docs/design/legacy.md
expect 0 "legacy.md" "修改未建模的旧设计时提示核对功能范围"
git restore --worktree docs/design/legacy.md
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
expect 1 "Missing.tla" "工作区修好链接也不能掩盖暂存错误"
expect 1 "暂存区" "提交钩子检查暂存内容" main --staged
git add "$doc"
printf '# 新设计\n' >"$doc"
expect 1 "new.md" "已暂存的正确版本不掩盖工作区缺失的说明"
expect 0 "检查通过" "提交钩子不要求暂存无关文档修改" main --staged
git restore --worktree "$doc"
commit_fixture
expect 0 "检查通过" "已提交的设计链接到本地模型"
echo '# 新设计' >"$doc"
expect 1 "new.md" "已建模的设计不能直接删除说明" HEAD
git restore --worktree "$doc"
echo 'CONSTANT N = 1' >"$dir/M.cfg"
git add "$dir/M.cfg"
git show "HEAD:$dir/M.cfg" >"$dir/M.cfg"
expect 1 "暂存" "工作区恢复原样也不能掩盖暂存的范围缩小"
expect 1 "不一致" "提交钩子不认可工作区另一个模型版本" main --staged
git restore --staged "$dir/M.cfg"
printf '%s\n' '\* 普通注释' '\* 预期反例：Live' 'PROPERTY Live' >"$dir/M.violation.cfg"
git add "$dir/M.violation.cfg"
git restore --source=HEAD --worktree "$dir/M.violation.cfg"
expect 1 "不一致" "普通注释把暂存的预期反例挤出首行" main --staged
git restore --staged "$dir/M.violation.cfg"
echo 'Spec == Init' >"$dir/Extra.tla"
printf '### TLA+ 模型\n\n[扩展](tla/demo/Extra.tla)\n' >"$doc"
git add "$doc"
expect 1 "Extra.tla" "未跟踪的模型不能满足暂存设计的链接"
git restore --source=HEAD --staged --worktree "$doc"
unlink "$dir/Extra.tla"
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
expect 1 "版本" "审查结论须绑定实际验证范围"
version=$(node "$ROOT/scripts/check-tla-docs.mjs" main 2>&1 | sed -n '/^- TLA+ 版本（demo）：/p' || true)
[[ "$version" =~ [a-f0-9]{64}$ ]]
echo "$version" >>"$record"
expect 0 "检查通过" "新增记录说明原因、独立审查结论和对应版本"
echo 'CONSTANT N = 1' >"$dir/Extra.cfg"
expect 1 "版本" "同主题新增场景使原审查失效"
unlink "$dir/Extra.cfg"
echo 'CONSTANT N = 4' >>"$dir/M.cfg"
git add "$dir/M.cfg"
git restore --source=HEAD --worktree "$dir/M.cfg"
expect 1 "暂存区" "未暂存的审查和工作区版本不能代替暂存的验证"
git restore --staged "$dir/M.cfg"
echo '\* 只补充说明' >>"$dir/M.cfg"
expect 0 "检查通过" "普通注释不使审查结论失效"
git add "$record" "$dir"
expect 0 "检查通过" "审查记录连同配置已暂存"
git restore --staged "$record" "$dir"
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

git restore --source=HEAD --staged --worktree "$dir"
printf '%s\n' "$reason" "$review" "$version" >"$record"
commit_fixture
expect 0 "检查通过" "已提交的审查对应当前主题"
printf 'CONSTANT N = 1\nINVARIANTS TypeOK Safe\n' >"$dir/M.cfg"
echo '# 第二个任务' >docs/0003-second.md
expect 1 "版本" "分支上一次的审查不覆盖后续修改"
commit_fixture
expect 1 "版本" "多提交区间内旧审查不得复用"

git checkout -qb new-topic main
mkdir -p docs/design/tla/new
cfg=docs/design/tla/new/Plan.cfg
echo 'CONSTANT N = 3' >"$cfg"
commit_fixture
expect 0 "检查通过" "分支首次提交新模型不要求范围审查"
echo 'CONSTANT N = 1' >"$cfg"
git add "$cfg"
expect 1 "范围（new）" "分支上后续提交缩减新模型同样要求审查" main --staged
commit_fixture
expect 1 "范围（new）" "CI 能发现分叉后首次提交又缩减的模型"
