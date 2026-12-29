#!/usr/bin/env bash
# 配置分词使用真实 TLC。状态探索按配置中的「\* 返回 <退出码> <输出>」模拟。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/tmp"
WORK="$(mktemp -d "$ROOT/tmp/check-tla-test.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

REPO="$WORK/repo"
TLA="$REPO/docs/design/tla"
mkdir -p "$REPO/scripts" "$TLA" "$WORK/bin" "$WORK/nojava"
cp "$ROOT/scripts/check-tla.sh" "$REPO/scripts/"
jar="$ROOT/.cache/tools/bin/tla2tools.jar"
REAL_JAVA=$(command -v java) || { echo '✗ 模型检查器自测需要 Java 8 或以上版本' >&2; exit 1; }
export REAL_JAVA

cat >"$WORK/bin/java" <<'EOF'
#!/usr/bin/env bash
if [[ " $* " == *" tlc2.tool.impl.ModelConfig "* ]]; then exec "$REAL_JAVA" "$@"; fi
while [[ $# -gt 0 ]]; do
  if [[ "$1" == -Djava.io.tmpdir=* ]]; then work=${1#*=}; fi
  if [[ "$1" == -config ]]; then
    if [[ -n "${CANCEL_TEST_PID:-}" ]]; then
      echo "$2" >>"$STARTED_CONFIGS"
      if [[ "$2" == */first/M.cfg ]]; then
        kill -TERM "$CANCEL_TEST_PID"
        # 等父进程处理取消，再像 TLC 一样创建状态目录。先清理后退出会留下它。
        until [[ -e "${work%/*}/cancelled" || ! -d "$work" ]]; do
          ((SECONDS < 15)) || exit 1
          sleep 0.01
        done
        mkdir -p "$work/state"
      fi
    fi
    if [[ -n "${BARRIER:-}" && "$2" == */M.cfg ]]; then
      topic=${2%/*}
      printf '%s\n' "$work" >"$BARRIER/${topic##*/}.dir"
      if [[ "$2" == */first/* ]]; then
        if ! read -r -t 15 <"$BARRIER/ready"; then echo "未等到另一个模块"; exit 1; fi
      else
        echo ready >"$BARRIER/ready"
      fi
    fi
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
failed=0
expect() {
  local want="$1" text="$2" name="$3" got=pass out
  out=$(PATH="${JAVA_DIR:-$WORK/bin}:$PATH" "$REPO/scripts/check-tla.sh" "$jar" "${@:4}" 2>&1) || got=fail
  if [[ "$got" != "$want" || "$out" != *"$text"* ]]; then
    echo "  ✗ $name（期望 $want 且包含「$text」，实际 $got）"
    echo "$out"
    failed=1
    return
  fi
  echo "  ✓ $name"
}

echo ">> check-tla.sh 自测"
expect fail "没有模型" "没有任何模型"

for key in first second; do
  topic "$key"
  cfg "$key" M.cfg "$PASS" "" "TypeOK Safe"
  cfg "$key" M.violation.cfg "$SAFE" Safe "TypeOK Safe"
done
mkdir -p "$WORK/barrier"
mkfifo "$WORK/barrier/ready"
# 保持管道打开，第二个模块先到时也能留下信号。
BARRIER="$WORK/barrier" TLA_JOBS=2 expect pass "second/M.cfg 通过" "同名模块并行执行" 9<>"$WORK/barrier/ready"
if [[ ! -s "$WORK/barrier/first.dir" || ! -s "$WORK/barrier/second.dir" ]] ||
    [[ $(<"$WORK/barrier/first.dir") == "$(<"$WORK/barrier/second.dir")" ]]; then
  echo "  ✗ 两个模块没有独立的临时目录"
  failed=1
fi
cfg first M.cfg "$SAFE" "" "TypeOK Safe"
TLA_JOBS=2 expect fail "first/M.cfg 未通过" "首个模块失败，其他模块成功仍须返回失败"
TLA_JOBS=0 expect fail "TLA_JOBS" "禁止 xargs 无上限并发"

# 第一份配置只向检查脚本发 TERM。等 xargs 也关闭输出后再核对，避免漏掉父进程退出后启动的任务。
code=0
PATH="$WORK/bin:$PATH" TLA_JOBS=1 STARTED_CONFIGS="$WORK/started" \
  bash -c 'export CANCEL_TEST_PID=$$; exec "$@"' _ "$REPO/scripts/check-tla.sh" "$jar" 2>&1 |
  cat >"$WORK/cancel.log" || code=$?
if [[ "$code" != 143 || $(<"$WORK/started") != docs/design/tla/first/M.cfg ]]; then
  echo "  ✗ 取消时退出码 $code，已启动配置：$(cat "$WORK/started")"
  failed=1
else
  echo "  ✓ 取消后不再运行剩余配置"
fi
if [[ -n $(find "$REPO/tmp" -mindepth 1 -print -quit) ]]; then
  echo "  ✗ 检查结束后残留临时目录"
  failed=1
fi
rm -rf "${TLA:?}/first" "$TLA/second"

topic a
cfg a M.cfg "$PASS" "" "TypeOK Safe" Live
cfg a M.rolling.cfg "$PASS" "" "TypeOK Safe"
cfg a M.unsafe.violation.cfg "$SAFE" Safe "TypeOK Safe"
cfg a M.stuck.violation.cfg "$LIVE" Live "TypeOK Safe" Live
expect pass "7 个不同状态" "通过与反例配置都符合预期"
mkdir "$WORK/nosort"
printf '%s\n' '#!/usr/bin/env bash' 'echo "模拟排序失败" >&2' 'exit 1' >"$WORK/nosort/sort"
chmod +x "$WORK/nosort/sort"
PATH="$WORK/nosort:$PATH" expect fail "模拟排序失败" "模块性质集合校验失败必须上报"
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

topic b
cfg b M.cfg "$PASS" "" "TypeOK"
expect fail "M.cfg 没有业务性质" "只有类型检查" b
cfg b M.rolling.cfg "$PASS" "" "TypeOK Safe"
cfg b M.violation.cfg "$SAFE" Safe "TypeOK Safe"
expect fail "M.cfg 没有业务性质" "场景配置不能代替默认配置检查业务性质" b
printf '%s\n' '\* 返回 0' 'SPECIFICATION Spec' '(*' 'INVARIANT Safe' 'CONSTANT Guard = TRUE' '*)' 'INVARIANT TypeOK' >"$TLA/b/M.cfg"
expect fail "M.cfg 没有业务性质" "块注释中的性质不能满足检查" b
unlink "$TLA/b/M.cfg"
expect fail "缺少默认配置" "只有滚动升级和反例" b

cfg b M.cfg "$PASS" "" "TypeOK Safe"
echo '(* safety *)' >>"$TLA/b/M.cfg"
expect pass "找到反例 Safe" "块注释不会增加待验证性质" b
touch "$TLA/b/N.tla"
expect fail "N.tla 缺少默认配置" "同主题内还有未检查的模块" b
cfg b N.cfg "$PASS" "" "TypeOK Safe"
expect fail "N.tla 的 Safe 没有对应的反例配置" "同名性质不能跨模块共用反例" b
cfg b N.violation.cfg "$SAFE" Safe "TypeOK Safe"
expect pass "N.violation.cfg 按预期找到反例 Safe" "两个模块各自验证同名性质" b

cfg b M.stuck.violation.cfg "$LIVE" Live "TypeOK Safe" Live
expect fail "M.tla 的 Live 仅出现在反例中" "正常方案漏查了仍有反例的活性" b
cfg b N.live.cfg "$PASS" "" "TypeOK Safe" Live
cfg b N.stuck.violation.cfg "$LIVE" Live "TypeOK Safe" Live
expect fail "M.tla 的 Live 仅出现在反例中" "其他模块的正常配置不能代替本模块" b
cfg b M.live.cfg "$PASS" "" "TypeOK Safe" Live
expect pass "M.live.cfg 通过" "同模块的补充场景也可验证反例性质" b
cfg b M.type.violation.cfg "$TYPE" TypeOK "TypeOK"
expect fail "TypeOK" "类型错误不能作为预期反例" b

# 使用真实 TLC，只有时序性质需要活性检查，纯安全性质可保留对称性约简。
topic live
cat >"$TLA/live/M.tla" <<'EOF'
---- MODULE M ----
EXTENDS TLC
CONSTANTS Actors, Fair
VARIABLE done
Sym == Permutations(Actors)
Next == done' = TRUE
Spec == (done = FALSE) /\ [][Next]_done /\ (Fair => WF_done(Next))
Live == <>done
Safe == Fair \/ ~done
====
EOF
cat >"$TLA/live/M.cfg" <<'EOF'
SPECIFICATION Spec
CONSTANTS Actors = {a, b} Fair = TRUE
PROPERTY Live
EOF
cat >"$TLA/live/M.violation.cfg" <<'EOF'
\* 预期反例：Live
SPECIFICATION Spec
CONSTANTS Actors = {a, b} Fair = FALSE
PROPERTY Live
EOF
JAVA_DIR=$(dirname "$REAL_JAVA") expect pass "找到反例 Live" "真实活性性质与反例" live
cp "$TLA/live/M.cfg" "$WORK/normal.cfg"
echo 'SYMMETRY Sym' >>"$TLA/live/M.cfg"
JAVA_DIR=$(dirname "$REAL_JAVA") expect fail "M.cfg 开启了 SYMMETRY" "正常配置不能在活性检查中用 SYMMETRY" live
cp "$WORK/normal.cfg" "$TLA/live/M.cfg"
echo 'SYMMETRY Sym' >>"$TLA/live/M.violation.cfg"
JAVA_DIR=$(dirname "$REAL_JAVA") expect fail "M.violation.cfg 开启了 SYMMETRY" "反例也不能忽略活性警告" live
printf '%s\n' 'SPECIFICATION Spec' 'CONSTANTS Actors = {a, b} Fair = TRUE' 'INVARIANT Safe' 'SYMMETRY Sym' >"$TLA/live/M.cfg"
printf '%s\n' '\* 预期反例：Safe' 'SPECIFICATION Spec' 'CONSTANTS Actors = {a, b} Fair = FALSE' 'INVARIANT Safe' >"$TLA/live/M.violation.cfg"
JAVA_DIR=$(dirname "$REAL_JAVA") expect pass "找到反例 Safe" "不拦截只有安全性质的 SYMMETRY" live
exit "$failed"
