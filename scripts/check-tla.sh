#!/usr/bin/env bash
# 用 TLC 检查 docs/design/tla/<主题>/ 下的设计模型（make tla）。
#   用法：scripts/check-tla.sh <tla2tools.jar> [主题]
# 配置文件名以第一个点之前的部分作为模块名：
#   <模块>.cfg、<模块>.<场景>.cfg                      必须通过
#   <模块>.violation.cfg、<模块>.<场景>.violation.cfg  必须找到开头「\* 预期反例：<性质名>」写明的反例
# 必须通过的配置检查的每条性质（TypeOK 除外）都要有反例配置，证明模型能发现违反它的情况。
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

# names <配置> <INVARIANT|PROPERT>：列出配置中的不变量或时序性质
names() {
  awk -v kind="^$2" '
    { sub(/\\\*.*/, ""); first = 1 }
    $1 ~ /^[A-Z_]+$/ && $1 ~ /^(SPEC|INIT|NEXT|CONST|INVARIANT|PROPERT|ACTION|SYMMETRY|VIEW|CHECK|ALIAS|POST)/ {
      on = ($1 ~ kind); first = 2
    }
    on { for (i = first; i <= NF; i++) print $i }
  ' "$1"
}

# violated <性质名> <配置> <退出码>：TLC 找到的反例是否就是指定的性质。
# TLC 退出码：11 死锁，12 违反不变量，13 违反时序性质。时序性质的报错不含名称，因此配置中只能有这一条
violated() {
  case "$3" in
    12) grep -qE "(Invariant|Action property) $1 is violated" "$work/out" ;;
    13) [[ "$(names "$2" PROPERT)" == "$1" ]] ;;
    *) return 1 ;;
  esac
}

check_violation() {
  local path=$1 code=$2 expected
  expected=$(sed -nE 's/^\\\* 预期反例：([A-Za-z_][A-Za-z0-9_]*)$/\1/p' "$path" | head -n 1)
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

failed=0
for dir in "${dirs[@]}"; do
  passing=0
  required=""
  shown=""
  for path in "$dir"*.cfg; do
    cfg=${path##*/}
    module=${cfg%%.*}
    [[ -f "$dir$module.tla" ]] || fail "$path 对应的 $module.tla 不存在"
    code=0
    run_tlc "$dir" "$module" "$cfg" || code=$?
    if [[ "$cfg" == *.violation.cfg ]]; then
      check_violation "$path" "$code"
      continue
    fi
    passing=$((passing + 1))
    required+="$(names "$path" INVARIANT)"$'\n'"$(names "$path" PROPERT)"$'\n'
    if [[ "$code" == 0 ]]; then
      states=$(sed -nE 's/^[0-9,]+ states generated, ([0-9,]+) distinct states found.*/\1/p' "$work/out" | tail -n 1)
      echo "✓ $path 通过（${states:-未知} 个不同状态）"
    else
      cat "$work/out" >&2
      report "$path 未通过（TLC 退出码 $code）"
    fi
  done
  [[ $passing -gt 0 ]] || report "$dir 没有必须通过的配置"
  while IFS= read -r name; do
    [[ -z "$name" || "$name" == TypeOK ]] || grep -qxF -- "$name" <<<"$shown" ||
      report "$dir 的 $name 没有对应的反例配置，不能证明模型会发现违反它的情况"
  done < <(sort -u <<<"$required")
done
exit "$failed"
