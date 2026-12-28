#!/usr/bin/env bash
# 对照 go test -json -list ^Test 与真实运行的事件流，只输出计数。命令见 docs/ops/p1-e2e.md。
set -euo pipefail
if [[ $# != 2 ]]; then
  echo "用法：check-e2e-results.sh <清单> <结果>" >&2
  exit 2
fi

# 忽略 make env 的非 JSON 提示。按包和顶层用例名比较，子用例的跳过同样阻断。
# 含真实 EVENTS 死信注入时，普通包必须先全部通过，再单独跑该用例并取得第二个主包通过事件。
if ! counts=$(jq -Rner --rawfile inventory "$1" --arg pkg github.com/linxin2429/Starling/test/e2e '
  def packages: map(select(.Action == "pass" and .Test == null) | .Package) | sort;
  def top: test("^Test[^[:space:]/]*$");
  [$inventory | split("\n")[] | fromjson? | objects] as $list
  | [inputs | fromjson? | objects | select(.Action != "output")] as $run
  | ([$list[] | select(.Action == "output") | [.Package, (.Output | rtrimstr("\n"))]
       | select(.[1] | top)] | sort) as $want
  | ([$run[] | select(.Action == "pass" and (.Test // "" | top)) | [.Package, .Test]] | sort) as $got
  | ($want | map(.[0]) | unique) as $pkgs
  | [$pkg, "TestDataDLQOverGateway"] as $poison
  | any($want[]; . == $poison) as $split
  | (if $split then ($pkgs + [$pkg] | sort) else $pkgs end) as $expected
  | [$run[] | select(.Action == "pass" and (.Test == null or (.Test | top))) | [.Package, .Test]] as $passes
  | select(($pkgs | index($pkg) != null and index($pkg + "/security") != null)
      and ($list | packages) == $pkgs and ($run | packages) == $expected
      and $want == ($want | unique) and $want == $got
      and (($split | not) or $passes[-2:] == [$poison, [$pkg, null]])
      and all(($list + $run)[]; .Action != "skip" and .Action != "fail"))
  | "通过 \($pkgs | length) 个包、\($got | length) 个顶层用例，无跳过"
' "$2" 2>/dev/null); then
  echo "e2e 结果不完整、有跳过或失败，请核对测试清单和 IOT_E2E_* 配置" >&2
  exit 1
fi
echo "✓ $counts"
