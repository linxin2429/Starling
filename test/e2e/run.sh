#!/usr/bin/env bash
# 普通验收完成后才注入截断事件。即使丢弃死信，缺失的物理来源证明仍会留在此发布代。
set -euo pipefail
cd "$(dirname "$0")/.."
go_cmd=${GO:-go}

# 枚举和显式选集按调用者的表达式原样执行一次，不追加用户未选择的测试。
for flag in "$@"; do
  if [[ $flag =~ ^--?(list|run|skip)(=|$) ]]; then
    exec "$go_cmd" test "$@" ./e2e/...
  fi
done

injection='^TestDataDLQOverGateway$'
"$go_cmd" test "$@" -skip "$injection" ./e2e/...
exec "$go_cmd" test "$@" -run "$injection" ./e2e
