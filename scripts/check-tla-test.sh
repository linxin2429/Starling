#!/usr/bin/env bash
# check-tla.sh 的自测（make test-scripts）。用替身 java 按配置中的「\* 返回 <退出码> <输出>」模拟 TLC，不依赖 Java。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/tmp"
WORK="$(mktemp -d "$ROOT/tmp/check-tla-test.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

REPO="$WORK/repo"
TLA="$REPO/docs/design/tla"
mkdir -p "$REPO/scripts" "$TLA" "$WORK/bin" "$WORK/nojava"
cp "$ROOT/scripts/check-tla.sh" "$REPO/scripts/"
touch "$WORK/tla2tools.jar"

cat >"$WORK/bin/java" <<'EOF'
#!/usr/bin/env bash
while [[ $# -gt 0 ]]; do
  if [[ "$1" == -config ]]; then
    echo "12 states generated, 7 distinct states found, 0 states left on queue."
    sed -nE 's/^\\\* 返回 [0-9]+ (.+)$/\1/p' "$2"
    exit "$(sed -nE 's/^\\\* 返回 ([0-9]+).*$/\1/p' "$2")"
  fi
  shift
done
EOF
cat >"$WORK/nojava/java" <<'EOF'
#!/usr/bin/env bash
exit 127
EOF
chmod +x "$WORK/bin/java" "$WORK/nojava/java"

readonly PASS='0'
readonly SAFE='12 Error: Invariant Safe is violated.'
readonly TYPE='12 Error: Invariant TypeOK is violated.'
readonly LIVE='13 Error: Temporal properties were violated.'
readonly DEADLOCK='11 Error: Deadlock reached.'

topic() {
  rm -rf "${TLA:?}/$1"
  mkdir -p "$TLA/$1"
  touch "$TLA/$1/M.tla"
}

# cfg <主题> <配置名> <TLC 返回> <预期反例，没有时为空> <不变量> [活性]
cfg() {
  {
    [[ -z "$4" ]] || printf '\\* 预期反例：%s\n' "$4"
    printf '\\* 返回 %s\nSPECIFICATION Spec\nCONSTANTS\n    N = 2\nINVARIANTS\n' "$3"
    printf '    %s\n' $5
    [[ -z "${6:-}" ]] || printf 'PROPERTIES\n    %s\n' "$6"
  } >"$TLA/$1/$2"
}

# expect <pass|fail> <输出中应包含的文字> <用例名> [主题]
expect() {
  local want="$1" text="$2" name="$3" got=pass out
  out=$(PATH="${JAVA_DIR:-$WORK/bin}:$PATH" "$REPO/scripts/check-tla.sh" "$WORK/tla2tools.jar" "${@:4}" 2>&1) || got=fail
  if [[ "$got" != "$want" || "$out" != *"$text"* ]]; then
    echo "  ✗ $name（期望 $want 且包含「$text」，实际 $got）"
    echo "$out"
    exit 1
  fi
  echo "  ✓ $name"
}

echo ">> check-tla.sh 自测"
expect fail "没有模型" "没有任何模型"

topic a
cfg a M.cfg "$PASS" "" "TypeOK Safe" Live
cfg a M.rolling.cfg "$PASS" "" "TypeOK Safe"
cfg a M.unsafe.violation.cfg "$SAFE" Safe "TypeOK Safe"
cfg a M.stuck.violation.cfg "$LIVE" Live "TypeOK Safe" Live
expect pass "7 个不同状态" "通过与反例配置都符合预期"
JAVA_DIR="$WORK/nojava" expect fail "没有可用的 Java" "缺少 Java"
expect fail "没有主题目录" "主题不存在" missing

topic b
cfg b M.cfg "$SAFE" "" "TypeOK Safe"
cfg b M.violation.cfg "$SAFE" Safe "TypeOK Safe"
expect fail "b/M.cfg 未通过" "应当通过的配置违反不变量"
expect pass "a/M.cfg 通过" "只检查指定的主题" a

cfg b M.cfg "$PASS" "" "TypeOK Safe"
expect pass "找到反例 Safe" "只有不变量的模型" b

cfg b M.violation.cfg "$PASS" Safe "TypeOK Safe"
expect fail "应当违反 Safe" "反例配置意外通过" b
cfg b M.violation.cfg "$TYPE" Safe "TypeOK Safe"
expect fail "找到的反例不是 Safe" "只违反了类型检查" b
cfg b M.violation.cfg "$DEADLOCK" Safe "TypeOK Safe"
expect fail "找到的反例不是 Safe" "模型正常结束被当作死锁" b
cfg b M.violation.cfg "$LIVE" Safe "TypeOK Safe" Live
expect fail "找到的反例不是 Safe" "违反的是另一条活性" b
cfg b M.violation.cfg "150 Error: Parsing failed." Safe "TypeOK Safe"
expect fail "运行出错" "反例配置本身有错" b
cfg b M.violation.cfg "$SAFE" "" "TypeOK Safe"
expect fail "须在开头写明" "没有写明预期的反例" b

cfg b M.violation.cfg "$SAFE" Safe "TypeOK Safe"
cfg b M.cfg "$PASS" "" "TypeOK Safe" Live
expect fail "Live 没有对应的反例配置" "有性质没有被证明能够违反" b

topic b
cfg b M.violation.cfg "$SAFE" Safe "TypeOK Safe"
expect fail "没有必须通过的配置" "只有反例配置" b

cfg b N.cfg "$PASS" "" "TypeOK Safe"
expect fail "N.tla 不存在" "配置没有对应的模块" b
