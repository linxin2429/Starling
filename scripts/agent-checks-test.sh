#!/usr/bin/env bash
# 用临时仓库验证分支差异、暂存内容和本地文件均计入清单，不运行清单内的命令。
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/tmp"
work=$(mktemp -d "$root/tmp/agent-checks.XXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
git init -q -b main
git config user.name test
git config user.email test@example.invalid
git config commit.gpgsign false
export BASE=main
check() { node "$root/scripts/agent-checks.mjs"; }

mkdir -p api/proto deploy/compose services/iam/internal/data/migrations docs/design/tla/demo
touch api/proto/service.proto go.mod README.md
git add .
git commit -qm init
git checkout -qb topic
[[ $(check) == "没有待检查的改动" ]]
if BASE=missing check >out 2>&1; then exit 1; fi
grep -q '检查 BASE' out
unlink out
echo "✓ 无差异和错误基线有不同结果"

git mv api/proto/service.proto 'old file'
git commit -qm move
echo 'module example' >go.mod
git add go.mod
: >go.mod
touch deploy/compose/new.yaml services/iam/internal/data/migrations/1.sql docs/design/tla/demo/Demo.tla
mkdir -p pkg/mq
touch pkg/mq/consumer.go
before=$(git status --porcelain --untracked-files=all)
result=$(check)
[[ $(git status --porcelain --untracked-files=all) == "$before" ]]
steps=$(awk '/^make / {print $2}' <<<"$result" | paste -sd, -)
[[ "$steps" == tla,generate,lint-breaking,test-integration,security,lint-helm,ci ]]
[[ "$result" == *"SPEC=demo"* && "$result" == *"独立审查"* && "$result" == *"事件或消息处理"* ]]
echo "✓ 分支上的移出、暂存后反向修改、未跟踪文件和多个检查原因按序合并"

mkdir -p docs/design/tla/second
touch docs/design/tla/second/Second.cfg
result=$(BASE=HEAD check)
[[ "$result" == *"make tla "* && "$result" != *"SPEC="* && "$result" != *"make generate"* ]]
echo "✓ 按指定基线检查，多个主题用全量 TLC"

git add .
git commit -qm fixtures
echo '文档' >>README.md
[[ $(BASE=HEAD check | awk '/^make / {print $2}') == ci ]]
echo "✓ 普通文档只列出必跑的 ci"

mkdir -p services/device/internal/{biz,service}
touch services/device/internal/service/consumer_status.go
[[ $(BASE=HEAD check | awk '/^make / {print $2}') == $'test-integration\nci' ]]
git add .
git commit -qm consumer
touch services/device/internal/biz/events.go
[[ $(BASE=HEAD check | awk '/^make / {print $2}') == $'test-integration\nci' ]]
echo "✓ 单独改动消费者或业务事件文件时提示集成测试"

git add .
git commit -qm events
mkdir -p services/data/internal/service
touch services/data/internal/service/ingest.go
[[ $(BASE=HEAD check | awk '/^make / {print $2}') == $'test-integration\nci' ]]
echo "✓ 单独改动数据写入消费者入口时提示集成测试"

git add .
git commit -qm ingest
git rm -q docs/design/tla/demo/Demo.tla
touch $'unrelated\nfile.proto.txt'
result=$(BASE=HEAD check)
[[ "$result" == *"涉及 2 个路径"* && "$result" != *"SPEC="* ]]
[[ $(awk '/^make / {print $2}' <<<"$result") == $'tla\nci' ]]
echo "✓ 删除主题时用全量 TLC，换行文件名按一个路径处理"

git add .
git commit -qm remove
mkdir -p deploy/observability/templates
touch deploy/observability/templates/rules.yaml
[[ $(BASE=HEAD check | awk '/^make / {print $2}') == $'lint-helm\nci' ]]
echo "✓ 单独修改可观测性 Helm 模板时提示 lint-helm"

git add .
git commit -qm rules
mkdir -p scripts
touch scripts/check-tla.sh docs/design/tla/second/Second.tla
result=$(BASE=HEAD check)
[[ "$result" != *"SPEC="* ]]
[[ $(awk '/^make / {print $2}' <<<"$result") == $'tla\ntest-tla\nci' ]]
echo "✓ 修改 TLC 检查器时提示完整模型检查与脚本自测，即使只改了一个主题"

printf 'go 1.21\nuse (\n ./pkg\n ./services/data\n ./services/device\n)\n' >go.work
git add .
git commit -qm tools
mkdir -p services/{data,device}/internal/data
touch services/{data,device}/internal/data/store.go
result=$(BASE=HEAD check)
[[ "$result" == *"make test-focus"* ]]
[[ "$result" == *"开发时先运行 make test-integration MODULES='services/data services/device'"* ]] || {
  echo "✗ 缺少改动模块的开发分片建议" >&2
  exit 1
}
[[ "$result" == *"独立审查"*$'\nmake test-integration  '*$'\nmake ci  '* ]]
[[ $(awk '/^make / {print $2}' <<<"$result") == $'test-integration\nci' ]]
echo "✓ 开发优先验证改动模块，审查与修改后仍须全仓集成和完整 CI"
