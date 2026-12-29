#!/usr/bin/env bash
# 目录提示和提交前清单必须识别同一批消息处理文件，包括已经移出的处理器。
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/tmp"
work=$(mktemp -d "$root/tmp/agent-messaging.XXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
git init -q -b main
git config user.name test
git config user.email test@example.invalid
git config commit.gpgsign false
mkdir -p .claude/rules scripts services/demo/internal/service
rule=.claude/rules/messaging.md
cp "$root/$rule" "$rule"
cp "$root/scripts/agent-rules.sh" scripts/
git add .
git commit -qm init
git checkout -qb topic

timer=services/demo/internal/service/timer.go
consumer() {
  printf '%s\n' 'package workflow' 'import bus "github.com/linxin2429/Starling/pkg/mq"' 'type Input = bus.Delivery' >"$timer"
}
check() {
  local result
  result=$(BASE="$1" node "$root/scripts/agent-checks.mjs")
  if [[ $(awk '/^make / {print $2}' <<<"$result" | paste -sd, -) != "$2" ]]; then
    echo "✗ 期望 $2，实际 $result" >&2
    exit 1
  fi
}

consumer
[[ $(./scripts/agent-rules.sh "$timer") == "$rule" ]]
check HEAD test-integration,ci
echo "✓ 文件名没有消息关键词，目录规则和检查清单均识别 MQ 别名导入"
git add "$timer"
echo 'package workflow' >"$timer"
check HEAD test-integration,ci
echo "✓ 工作区移除暂存的 MQ 导入时仍能发现"
git commit -qm inbox
touch services/demo/internal/service/register.go
git mv "$timer" README.md
[[ $(./scripts/agent-rules.sh services/demo/internal/service) == "$rule" ]]
unlink services/demo/internal/service/register.go
rmdir services/demo/internal/service
[[ $(./scripts/agent-rules.sh services/demo/internal/service) == "$rule" ]]
check HEAD test-integration,ci
git add .
git commit -qm move
check HEAD~1 test-integration,ci
echo "✓ 消息处理文件移出服务目录后仍核对 HEAD 与分支基线"
mkdir -p services/demo/internal/service
echo 'package workflow' >"$timer"
[[ -z $(./scripts/agent-rules.sh "$timer") ]]
check HEAD ci
echo "✓ 普通业务文件不会触发消息检查"
git add .
git commit -qm ordinary
for dir in data/internal/biz/ingest connector/internal/biz/connevent demo/internal/consumer; do
  path=services/$dir/write.go
  mkdir -p "services/$dir"
  echo 'package worker' >"$path"
  [[ $(./scripts/agent-rules.sh "$path") == "$rule" ]]
  check HEAD test-integration,ci
  git add "$path"
  git commit -qm worker
done
echo "✓ 消息关键词仅在目录名中仍会提示规则与集成测试"
[[ $(./scripts/agent-rules.sh services/data/internal/service/ingest.go) == "$rule" ]]
echo "✓ 尚未创建的写入消费者按路径提示"
echo '# 未提供路径' >"$rule"
if ./scripts/agent-rules.sh --messaging HEAD </dev/null 2>error; then exit 1; fi
grep -q '缺少 paths' error
echo "✓ 规则无法读取时清单不能静默忽略"
