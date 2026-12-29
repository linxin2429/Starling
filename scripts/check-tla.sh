#!/usr/bin/env bash
# 用 TLC 检查 docs/design/tla/<主题>/ 下的设计模型（make tla）。
#   用法：scripts/check-tla.sh <tla2tools.jar> [主题]
# 配置文件名以第一个点之前的部分作为模块名：
#   <模块>.cfg、<模块>.<场景>.cfg                      必须通过
#   <模块>.violation.cfg、<模块>.<场景>.violation.cfg  必须找到开头「\* 预期反例：<性质名>」写明的反例
# 每个模块都需要默认配置，正常场景的业务性质与预期反例按模块双向核对。
# 只有通过的配置时，约束写得过松或动作从未发生也会显示通过。
set -euo pipefail
shopt -s nullglob

cd "$(dirname "$0")/.."

fail() {
  echo "✗ $*" >&2
  exit 1
}

report() {
  echo "✗ $*" >&2
  failed=1
}

[[ $# -ge 1 && $# -le 2 ]] || fail "用法：$0 <tla2tools.jar> [主题]"
jar=$1
topic=${2:-}
[[ -f "$jar" ]] || fail "找不到 $jar，请执行 make tools-tla"
java -version >/dev/null 2>&1 || fail "没有可用的 Java，TLC 需要 Java 8 或以上版本"

if [[ -n "$topic" ]]; then
  [[ -d "docs/design/tla/$topic" ]] || fail "没有主题目录 docs/design/tla/$topic"
  dirs=("docs/design/tla/$topic/")
else
  dirs=(docs/design/tla/*/)
fi
[[ ${#dirs[@]} -gt 0 ]] || fail "docs/design/tla 下没有模型"

mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/check-tla.XXXXXX")
trap 'rm -rf "$work"' EXIT

# run_tlc <目录> <模块> <配置>，返回 TLC 的退出码。TLC 按秒命名状态目录，每次运行使用单独的 metadir 以免重名
run_tlc() {
  local meta
  meta=$(mktemp -d "$work/meta.XXXXXX")
  java -XX:+UseParallelGC -XX:-UsePerfData -Djava.io.tmpdir="$work" -cp "$jar" tlc2.TLC \
    -workers auto -metadir "$meta" -config "$1$3" "$1$2.tla" >"$work/out" 2>&1
}

# 复用 TLC 的分词器以处理嵌套块注释和字符串。v1.7.4 的 ModelConfig 将每个词单独写到 stderr。
names() {
  if ! java -XX:-UsePerfData -Djava.io.tmpdir="$work" -cp "$jar" tlc2.tool.impl.ModelConfig "$1" 2>"$work/tokens"; then
    cat "$work/tokens" >&2
    fail "$1 无法读取配置"
  fi
  awk -v kind="${2:-all}" '
    /^INVARIANTS?$/ { on = (kind == "all"); next }
    /^PROPERT(Y|IES)$/ { on = 1; next }
    /^(SPECIFICATION|INIT|NEXT|CONSTANTS?|CONSTRAINTS?|ACTION_CONSTRAINTS?|SYMMETRY|VIEW|CHECK_DEADLOCK|TYPE|TYPE_CONSTRAINT)$/ { on = 0 }
    on { print }
  ' "$work/tokens"
}

# violated <性质名> <配置> <退出码>：TLC 找到的反例是否就是指定的性质。
# TLC 退出码：11 死锁，12 违反不变量，13 违反时序性质。时序性质的报错不含名称，因此配置中只能有这一条
violated() {
  case "$3" in
    12) grep -qE "(Invariant|Action property) $1 is violated" "$work/out" ;;
    13) [[ "$(names "$2" properties)" == "$1" ]] ;;
    *) return 1 ;;
  esac
}

check_violation() {
  local path=$1 code=$2 expected
  expected=$(sed -nE '1s/^\\\* 预期反例：([A-Za-z_][A-Za-z0-9_]*)$/\1/p' "$path")
  if [[ -z "$expected" ]]; then
    report "$path 须在开头写明「\\* 预期反例：<性质名>」"
  elif violated "$expected" "$path" "$code"; then
    echo "✓ $path 按预期找到反例 $expected"
    shown+="$expected"$'\n'
  elif [[ "$code" == 0 ]]; then
    report "$path 应当违反 $expected，实际通过，模型没有覆盖它要防止的问题"
  else
    cat "$work/out" >&2
    case "$code" in
      11 | 12 | 13) report "$path 找到的反例不是 $expected（TLC 退出码 $code）" ;;
      *) report "$path 运行出错（TLC 退出码 $code）" ;;
    esac
  fi
}

check_module() {
  local spec=$1 module path cfg code states properties name required="" shown=""
  module=${spec##*/}
  module=${module%.tla}
  if [[ ! -f "$dir$module.cfg" ]]; then
    report "$spec 缺少默认配置 $module.cfg（没有必须通过的配置）"
    return
  fi
  for path in "$dir$module.cfg" "$dir$module".*.cfg; do
    cfg=${path##*/}
    code=0
    run_tlc "$dir" "$module" "$cfg" || code=$?
    # 固定版本的 TLC 能区分 PROPERTY 中的安全性质和需检查活性的时序性质。
    if grep -qF 'Warning: Declaring symmetry during liveness checking' "$work/out"; then
      report "$path 开启了 SYMMETRY，可能漏报活性反例，请移除对称性约简后重跑"
      continue
    fi
    awk -v path="$path" '/^Warning:/ { print path, $0 }' "$work/out" >&2
    if [[ "$cfg" == *.violation.cfg ]]; then
      check_violation "$path" "$code"
      continue
    fi
    properties=$(names "$path" | awk '$0 != "TypeOK"')
    required+="$properties"$'\n'
    if [[ "$code" == 0 && -z "$properties" ]]; then
      report "$path 没有业务性质（TypeOK 只检查类型）"
    elif [[ "$code" == 0 ]]; then
      states=$(sed -nE 's/^[0-9,]+ states generated, ([0-9,]+) distinct states found.*/\1/p' "$work/out" | tail -n 1)
      echo "✓ $path 通过（${states:-未知} 个不同状态）"
    else
      cat "$work/out" >&2
      report "$path 未通过（TLC 退出码 $code）"
    fi
  done
  while IFS= read -r name; do
    [[ -z "$name" ]] || grep -qxF -- "$name" <<<"$shown" ||
      report "$spec 的 $name 没有对应的反例配置，不能证明模型会发现违反它的情况"
  done < <(sort -u <<<"$required")
  while IFS= read -r name; do
    [[ -z "$name" ]] || grep -qxF -- "$name" <<<"$required" ||
      report "$spec 的 $name 仅出现在反例中，正常配置必须检查同一业务性质（TypeOK 不计）"
  done < <(sort -u <<<"$shown")
}

failed=0
for dir in "${dirs[@]}"; do
  for path in "$dir"*.cfg; do
    cfg=${path##*/}
    module=${cfg%%.*}
    [[ -f "$dir$module.tla" ]] || fail "$path 对应的 $module.tla 不存在"
  done
  specs=("$dir"*.tla)
  [[ ${#specs[@]} -gt 0 ]] || fail "$dir 没有模型"
  for spec in "${specs[@]}"; do
    check_module "$spec"
  done
done
exit "$failed"
