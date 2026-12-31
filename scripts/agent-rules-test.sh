#!/usr/bin/env bash
# agent-rules.sh 的自测：在 ./tmp 下的临时 git 仓库中验证按路径查询，以及每类失效引用都会被发现（make test-scripts）。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/tmp"
WORK="$(mktemp -d "$ROOT/tmp/agent-rules-test.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

REPO="$WORK/repo"
mkdir -p "$REPO"/{scripts,.claude/rules,docs/adr,docs/standards,pkg/db,services/iam/internal/data/migrations}
cd "$REPO"
cp "$ROOT/scripts/agent-rules.sh" scripts/
git init -q -b main
printf 'tmp/\n' >.gitignore
printf 'ci: ## 门禁\n' >Makefile
printf 'package db\n\nfunc InTx() {}\n' >pkg/db/tx.go
printf -- '- **PG-55 必须**：示例。\n' >docs/standards/pg.md
touch docs/adr/0017-valkey.md docs/0263-queue.md services/iam/internal/data/migrations/1.sql services/iam/internal/data/repo.go
printf '# 约定\n\n运行 `make ci`。\n' >AGENTS.md
printf '# 未解决的问题\n\n`InTx`（0263）。\n' >docs/open-issues.md

# rule <正文> [paths 中的通配]...
rule() {
  local body="$1" p
  shift
  {
    printf -- '---\npaths:\n'
    for p in "$@"; do printf -- '  - "%s"\n' "$p"; done
    printf -- '---\n\n# 示例\n\n%s\n' "$body"
  } >.claude/rules/a.md
}

# expect <pass|fail> <输出中应包含的文字> <用例名>
expect() {
  local want="$1" text="$2" name="$3" got=pass out
  out=$(./scripts/agent-rules.sh --check 2>&1) || got=fail
  if [[ "$got" != "$want" || "$out" != *"$text"* ]]; then
    echo "  ✗ $name（期望 $want 且包含「$text」，实际 $got）"
    echo "$out"
    exit 1
  fi
  echo "  ✓ $name"
}

# applies <期望的规则文件，没有时为空> <路径>
applies() {
  local got
  got=$(./scripts/agent-rules.sh "$2")
  if [[ "$got" != "$1" ]]; then
    echo "  ✗ $2 应适用「$1」，实际「$got」"
    exit 1
  fi
  echo "  ✓ $2 适用「${1:-无}」"
}

echo ">> agent-rules.sh 自测"
rule '正文。' 'services/*/internal/data/**/*.go'
applies .claude/rules/a.md services/iam/internal/data/repo.go
applies .claude/rules/a.md services/iam/internal/data/pg/new.go
applies .claude/rules/a.md "$REPO/services/iam/internal/data/repo.go"
applies .claude/rules/a.md services/iam/internal/data
applies .claude/rules/a.md ./services/
applies .claude/rules/a.md services/iam/./internal/../internal/data/new.go
[[ $(cd services/iam && ../../scripts/agent-rules.sh ./internal/data/sub/new.go) == "$REPO/.claude/rules/a.md" ]]
if GIT_DIR=missing ./scripts/agent-rules.sh services/iam/internal/data >/dev/null 2>&1; then
  echo "  ✗ 读取目录失败应返回错误"
  exit 1
fi
applies "" services/iam/internal/data/migrations/1.sql
applies "" services/a/b/internal/data/repo.go
applies "" pkg/db/tx.go
applies "" pkg
if [[ "$(./scripts/agent-rules.sh pkg/db/tx.go 2>&1)" != *"没有适用的目录规则"* ]]; then
  echo "  ✗ 没有适用规则时应当说明"
  exit 1
fi
echo "  ✓ 没有适用规则时给出说明"

# 会话在仓库根目录启动时，worktree 中的文件带有 .worktree/<名称>/ 前缀
git add .claude/rules/a.md scripts/agent-rules.sh
git -c user.name=t -c user.email=t@example.com -c commit.gpgsign=false commit -q -m init
git worktree add -q .worktree/feat -b feat
mkdir -p .worktree/feat/services/new/internal/data
touch .worktree/feat/services/new/internal/data/repo.go
branch_rule=.worktree/feat/.claude/rules/a.md
applies "$branch_rule" .worktree/feat/services/new/internal/data/repo.go
applies "$branch_rule" .worktree/feat/services/new
applies "$branch_rule" "$REPO/.worktree/feat"
applies "" .worktree/feat/pkg/db/tx.go
(cd .worktree/feat && rule '分支。' 'pkg/db/**')
applies "" .worktree/feat/services/new/internal/data/repo.go
applies "$branch_rule" .worktree/feat/pkg/db/tx.go
git worktree add -q .worktree/other -b other
(cd .worktree/other && rule '另一个分支。' 'docs/**')
(
  cd .worktree/feat
  applies .claude/rules/a.md pkg/db/tx.go
  applies "$REPO/.claude/rules/a.md" ../../services/iam/internal/data/repo.go
  applies "$REPO/.worktree/other/.claude/rules/a.md" ../other/docs/design/test.md
  applies "" "$WORK/docs/design/test.md"
)

# hook <期望的规则文件，没有时为空> <cwd> <补丁> <用例名>
hook() {
  local want="$1" got
  got=$(jq -n --arg cwd "$2" --arg patch "$3" \
    '{hook_event_name: "PreToolUse", tool_name: "apply_patch", cwd: $cwd, tool_input: {command: $patch}}' |
    ./scripts/agent-rules.sh --hook 2>&1)
  if [[ -n "$want" ]]; then
    jq -e --arg want "$want" '.hookSpecificOutput
      | .hookEventName == "PreToolUse" and (.additionalContext | split("\n")[1:] == ($want | split("\n")))' <<<"$got" >/dev/null || got="错误：$got"
  fi
  if [[ "$got" == 错误* || (-z "$want" && -n "$got") ]]; then
    echo "  ✗ $4，应提示「$want」，实际「$got」"
    exit 1
  fi
  echo "  ✓ $4"
}

data=services/iam/internal/data
hook .claude/rules/a.md "$REPO" "*** Begin Patch
*** Update File: $data/repo.go
@@
-a
+b
*** End Patch" "hook 提示被修改文件的规则"
hook .claude/rules/a.md "$REPO" "*** Add File: $REPO/$data/new.go" "hook 识别绝对路径"
hook "$REPO/.claude/rules/a.md" "$REPO/services/iam" "*** Update File: internal/data/repo.go" "hook 按会话目录解析相对路径"
hook "$REPO/.claude/rules/a.md" "$REPO/services/iam" "*** Add File: ./internal/data/sub/new.go" "子目录中使用 ./ 新建文件"
hook "$REPO/.claude/rules/a.md" "$REPO/services/iam" "*** Delete File: ../../$data/repo.go" "子目录中使用 ../ 删除文件"
hook "" "$REPO" "*** Update File: $data/../../../../pkg/db/tx.go" "跨目录后按实际目标匹配"
hook ".claude/rules/a.md"$'\n'"$branch_rule" "$REPO" "*** Update File: $data/repo.go
*** Move to: .worktree/feat/pkg/db/tx.go" "跨工作树移动时同时返回两个版本的规则"
(
  cd .worktree/feat
  hook "$REPO/.claude/rules/a.md"$'\n'"$REPO/.worktree/other/.claude/rules/a.md" "$PWD" \
    "*** Update File: ../../$data/repo.go
*** Move to: ../other/docs/design/test.md" "分支树启动的 hook 可识别主树和同级工作树"
)
[[ $(./scripts/agent-rules.sh "$data/repo.go" .worktree/feat/pkg/db/tx.go "$data/new.go") == \
  ".claude/rules/a.md"$'\n'"$branch_rule" ]]
hook .claude/rules/a.md "$REPO" "*** Update File: pkg/db/tx.go
*** Move to: $data/tx.go" "hook 识别移动后的路径"
hook "" "$REPO" "*** Update File: pkg/db/tx.go
+*** Update File: $data/repo.go" "hook 不把补丁内容当作路径，没有规则时不输出"
if ./scripts/agent-rules.sh --hook <<<'不是 JSON' >/dev/null 2>&1; then
  echo "  ✗ hook 输入无法解析时应当报错"
  exit 1
fi
echo "  ✓ hook 输入无法解析时报错"

good='见 PG-55、ADR-0017、0263 与 `pkg/db/tx.go` 的 `InTx`，运行 `make ci`，结果在 `tmp/out/`，权限为 `0600`，模板为 `docs/NNNN-<名称>.md`。'
rule "$good" 'pkg/db/**' 'services/**/*.sql'
expect pass "1 份规则" "引用都有效"

rule "$good" 'pkg/dbx/**'
expect fail "没有匹配到任何文件" "通配没有匹配到文件"
rule "$good" 'pkg/{db,mq}/**'
expect fail "只能使用" "通配包含花括号"
rule "$good"
expect fail "缺少 paths" "没有 paths"

rule '`pkg/db/gone.go`' 'pkg/db/**'
expect fail "pkg/db/gone.go 不存在" "文件已移走"
rule '`make gone`' 'pkg/db/**'
expect fail "没有目标 gone" "make 目标已删除"
rule '`db.InOldTx`' 'pkg/db/**'
expect fail "找不到 db.InOldTx" "函数已改名"
rule 'PG-99' 'pkg/db/**'
expect fail "没有 PG-99" "规则编号不存在"
rule 'ADR-0099' 'pkg/db/**'
expect fail "ADR-0099 不存在" "ADR 不存在"
rule '0299' 'pkg/db/**'
expect fail "改动记录 0299 不存在" "改动记录不存在"

rule "$good" 'pkg/db/**'
printf '# 约定\n\n运行 `make gone`。\n' >AGENTS.md
expect fail "AGENTS.md" "AGENTS.md 中的引用失效"
printf '# 约定\n\n运行 `make ci`。\n' >AGENTS.md
printf '# 未解决的问题\n\n`InOldTx`（0263）。\n' >docs/open-issues.md
expect fail "docs/open-issues.md：代码中找不到 InOldTx" "清单中的问题已随代码消失"
