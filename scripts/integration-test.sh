#!/usr/bin/env bash
# 同一把测试锁下创建两个独立目录。用管道控制测试退出，不等待真实机器上的全仓作业。
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/tmp"
work=$(mktemp -d "$root/tmp/integration.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
mkfifo events release
exec 3<>events 4<>release
for tree in a b; do
  mkdir -p "$tree"/{api,pkg,services/data,scripts}
  cp "$root/Makefile" "$tree/"
  ln -s "$root/scripts/integration.py" "$tree/scripts/driver.py"
  cat >"$tree/scripts/integration.py" <<'EOF'
from pathlib import Path
from driver import run
run(Path.cwd().parent / "host")
EOF
done
cat >go <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ $1 == list ]]; then
  printf '%s\n' "${LIST_ROOT:-$PWD}"/{api,pkg,services/data}
  if [[ -n ${BAD_LIST:-} ]]; then echo '枚举中断' >&2; exit 1; fi
  exit 0
fi
tree=${PWD#"$WORK/"}
module=${tree#*/}
tree=${tree%%/*}
[[ $* == 'test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile='*' ./...' ]]
[[ $TMPDIR == "$WORK/$tree/tmp/gotest" && -d $TMPDIR ]]
for arg; do
  if [[ $arg == -coverprofile=* ]]; then echo "$module" >"${arg#*=}"; fi
done
echo "$module" >>"$WORK/$tree/calls"
if [[ $module == api && -n ${HOLD:-} ]]; then
  echo "$tree running $PPID" >"$WORK/events"
  read -r -t 20 _ <"$WORK/release"
fi
if [[ $module == "${FAIL_MODULE:-}" ]]; then echo "$module 测试失败" >&2; exit 1; fi
EOF
chmod +x go
fixture() {
  local tree=$1
  shift
  env -i PATH="$PATH" WORK="$work" HOLD="${HOLD:-}" FAIL_MODULE="${FAIL_MODULE:-}" BAD_LIST="${BAD_LIST:-}" \
    LIST_ROOT="${LIST_ROOT:-}" ${AMBIENT:+"$AMBIENT"} \
    make --no-print-directory -C "$tree" GO="$work/go" test-integration "$@"
}
event() {
  if ! read -r -t 15 line <&3 || [[ $line != *"$1"* ]]; then
    echo "✗ 期望 $1，实际 ${line:-超时}" >&2
    exit 1
  fi
}

HOLD=1 fixture a >a/log 2>&3 &
first=$!
event 'a running'
HOLD=1 fixture b SHARD=1/1 >b/log 2>&3 &
second=$!
event '等待本机全仓集成'
echo go >&4
wait "$first"
event 'b running'
echo go >&4
wait "$second"
diff -u a/calls b/calls
echo '✓ 不同工作树的全仓与 1/1 互斥，先后完成相同清单'

HOLD=1 fixture a MODULES='services/data api pkg' >a/log 2>a/stop &
first=$!
event 'a running'
driver=${line##* }
fixture b SHARD=2/3 >b/log
[[ $(<b/.cache/cover-integration/pkg.out) == pkg ]]
fixture a SHARD=3/3 >a/partial 2>&3 &
writer=$!
event '等待本工作树'
kill -TERM "$driver"
if wait "$first"; then exit 1; fi
HOLD=1 fixture b >b/log 2>&3 &
second=$!
event '等待本机全仓集成'
echo go >&4
event 'b running'
echo go >&4
wait "$second"
wait "$writer"
[[ $(<a/.cache/cover-integration/services_data.out) == services/data ]]
echo '✓ 局部分片跨树并行，同树串行，调度进程中断后由 Go 命令持锁至退出'

: >a/calls
fixture a MODULES='services/data api api' >log
diff -u <(printf 'api\nservices/data\n') a/calls
cover=a/.cache/cover-integration
[[ $(<"$cover/api.out") == api && $(<"$cover/services_data.out") == services/data && ! -e $cover/pkg.out ]]
fixture a SHARD=1/2 >log
[[ $(<"$cover/api.out") == api && $(<"$cover/services_data.out") == services/data && ! -e $cover/pkg.out ]]
echo '✓ 多模块按原顺序去重，覆盖率与数字分片一致'

: >a/calls
for shard in 0/2 1/0 2/1 1/2/3 1/n 4/4; do
  if fixture a SHARD="$shard" >log 2>&1; then exit 1; fi
  grep -q SHARD log
done
if fixture a SHARD=1/2 MODULES=pkg >log 2>&1 || fixture a MODULES='pkg missing' >log 2>&1; then exit 1; fi
grep -q missing log
if BAD_LIST=1 fixture a SHARD=1/2 >log 2>&1; then exit 1; fi
grep -q 枚举中断 log
[[ ! -s a/calls && -s $cover/api.out ]]
if FAIL_MODULE=pkg fixture a >log 2>&1; then exit 1; fi
grep -q 'pkg 测试失败' log
diff -u <(printf 'api\npkg\n') a/calls
[[ ! -e $cover ]]
fixture a SHARD=2/3 >log
[[ -e $cover/pkg.out && ! -e $cover/api.out && ! -e $cover/services_data.out ]]
echo '✓ 无效选择和枚举错误在执行前阻断，测试失败不发布覆盖率，重试只发布本轮结果'

failed=0
for name in SHARD=1/3 MODULES=pkg; do
  if AMBIENT=$name fixture a >log 2>&1 || ! grep -q '命令行' log; then
    echo "✗ 环境变量 $name 应在测试前显式报错"
    failed=1
  fi
done
fixture a SHARD=2/3 >log
mkdir -p a/tmp/one
touch a/tmp/one/old.out
fixture a SHARD=1/3 COVER_IT_DIR=tmp/one >log
if [[ ! -e a/tmp/one/api.out || -e a/tmp/one/old.out || ! -e $cover/pkg.out ]]; then
  echo '✗ 自定义 COVER_IT_DIR 应单独更新且保留默认目录'
  failed=1
fi
ln -s a alias
if ! LIST_ROOT="$work/alias" fixture a MODULES=pkg >log 2>&1; then
  cat log >&2
  echo '✗ 模块清单的工作树路径可以是符号链接'
  failed=1
fi
if ((failed)); then exit 1; fi
echo '✓ 阻止环境变量选片，保留自定义目录和符号链接入口'
