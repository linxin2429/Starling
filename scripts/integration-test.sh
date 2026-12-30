#!/usr/bin/env bash
# 同一把测试锁下创建两个独立目录。用管道控制测试退出，不等待真实机器上的全仓作业。
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/tmp"
work=$(mktemp -d "$root/tmp/integration.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
mkfifo events release.{api,pkg,data,iam}
exec 3<>events 4<>release.api 5<>release.pkg 6<>release.data 8<>release.iam
for tree in a b d; do
  mkdir -p "$tree"/{api,pkg,services/{data,iam},scripts}
  cp "$root/Makefile" "$tree/"
  touch "$tree/scripts/integration-verified.txt"
  ln -s "$root/scripts/integration.py" "$tree/scripts/driver.py"
  cat >"$tree/scripts/integration.py" <<'EOF'
import signal
from pathlib import Path
from driver import run
# 后台作业继承了忽略 SIGINT 的设置，恢复成终端中的行为。
signal.signal(signal.SIGINT, signal.default_int_handler)
run(Path.cwd().parent / "host")
EOF
done
cat >go <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ $1 == env ]]; then echo '{"GOFLAGS":""}'; exit 0; fi
if [[ $1 == list ]]; then
  if [[ $* == *-test* ]]; then
    for pattern in "$@"; do
      [[ "$pattern" == ./*/... ]] || continue
      module=${pattern#./}
      module=${module%/...}
      printf '{"ImportPath":"%s","Dir":"%s/%s","Match":["./%s/..."]}\n' "$module" "$PWD" "$module" "$module"
    done
    exit 0
  fi
  printf '%s\n' "${LIST_ROOT:-$PWD}"/{api,pkg,services/data}
  if [[ $PWD == "$WORK/c" ]]; then printf '%s\n' "$PWD"/{apps/simulator,services/iam}; fi
  if [[ $PWD == "$WORK/d" ]]; then printf '%s\n' "$PWD/services/iam"; fi
  if [[ -n ${BAD_LIST:-} ]]; then echo '枚举中断' >&2; exit 1; fi
  exit 0
fi
tree=${PWD#"$WORK/"}
module=${tree#*/}
tree=${tree%%/*}
if [[ $tree/$module == d/services/iam ]]; then PACKAGES=8; fi
[[ $* == "test -p=$PACKAGES"' -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile='*' ./...' ]]
[[ $TMPDIR == "$WORK/$tree/tmp/gotest" && -d $TMPDIR ]]
for arg; do
  if [[ $arg == -coverprofile=* && $module != "${NO_PROFILE:-}" ]]; then
    if [[ $tree == c ]]; then
      printf 'mode: atomic\nexample.org/repo/%s/value.go:2.16,2.28 1 1\n' "$module" >"${arg#*=}"
    else
      echo "$module" >"${arg#*=}"
    fi
  fi
done
echo "$module" >>"$WORK/$tree/calls"
echo "$module 开始"
echo $$ >"$WORK/$tree/pid.${module##*/}"
if [[ " ${HOLD:-} " == *" $module "* ]]; then
  echo "$tree running $module $PPID" >"$WORK/events"
  read -r -t 20 _ <"$WORK/release.${module##*/}"
fi
if [[ " ${BULK:-} " == *" $module "* ]]; then printf '%0200000d\n' 0; fi
if [[ $module == "${FAIL_MODULE:-}" ]]; then echo "$module 测试失败" >&2; exit 3; fi
echo "$module 完成"
EOF
chmod +x go
fixture() {
  local tree=$1
  shift
  env -i PATH="$PATH" WORK="$work" HOLD="${HOLD:-}" FAIL_MODULE="${FAIL_MODULE:-}" BAD_LIST="${BAD_LIST:-}" \
    GOMAXPROCS=8 IT_LANES="${LANES:-1}" PACKAGES="${PACKAGES:-8}" \
    BULK="${BULK:-}" NO_PROFILE="${NO_PROFILE:-}" \
    LIST_ROOT="${LIST_ROOT:-}" ${AMBIENT:+"$AMBIENT"} \
    make --no-print-directory -C "$tree" GO="$work/go" test-integration "$@"
}
event() {
  if ! read -r -t 15 line <&3 || [[ $line != *"$1"* ]]; then
    echo "✗ 期望 $1，实际 ${line:-超时}" >&2
    exit 1
  fi
}

# 1 秒内没有新事件。
idle() {
  if read -r -t 1 line <&3; then
    echo "✗ 不应出现 $line" >&2
    exit 1
  fi
}

# 使用真实 Go 构建清单，执行测试时只记录各模块收到的包，避免自测本身启动容器。
(
  goroot=$(cd "$root" && go env GOROOT)
  mkdir -p select/{scripts,dep/{bridge,shared},app/{pure,mixed,external,reader,bridge,client,variant},test/plain,solo}
  cd select
  cp "$root/scripts/integration.py" "$root/scripts/integration-compare.py" scripts/
  printf 'go 1.25\nuse (\n ./app\n ./dep\n ./test\n ./solo\n)\n' >go.work
  printf 'module example.org/app\ngo 1.25\n' >app/go.mod
  printf 'module example.org/dep\ngo 1.25\n' >dep/go.mod
  printf 'module example.org/test\ngo 1.25\n' >test/go.mod
  echo 'package test' >test/p.go
  printf 'package plain\nimport "testing"\nfunc TestPlain(t *testing.T) {}\n' >test/plain/p_test.go
  printf 'module example.org/solo\ngo 1.25\n' >solo/go.mod
  cp test/plain/p_test.go solo/
  for pkg in pure mixed external reader bridge client variant; do
    echo "package $pkg" >"app/$pkg/p.go"
  done
  echo 'package dep' >dep/plain.go
  echo 'package shared' >dep/shared/shared.go
  echo 'import _ "example.org/dep/shared"' >>app/external/p.go
  printf '//go:build integration\n\npackage dep\n' >dep/extra.go
  printf 'package bridge\nimport _ "example.org/dep"\n' >dep/bridge/use.go
  for pkg in pure mixed client; do
    printf 'package %s\nimport "testing"\nfunc TestPlain(t *testing.T) {}\n' "$pkg" >"app/$pkg/p_test.go"
  done
  printf '//go:build !local\n\npackage pure\nimport "testing"\nfunc TestTagged(t *testing.T) {}\n' >app/pure/tagged_test.go
  printf '//go:build integration\n\npackage mixed_test\nimport "testing"\nfunc TestExtra(t *testing.T) {}\n' >app/mixed/i_test.go
  printf 'package external_test\nimport ("testing"; _ "example.org/app/external")\nfunc TestExternal(t *testing.T) {}\n' >app/external/p_test.go
  printf 'package reader_test\nimport ("testing"; _ "example.org/app/pure")\nfunc TestCross(t *testing.T) {}\n' >app/reader/r_test.go
  printf 'package client\nimport _ "example.org/dep/bridge"\n' >app/client/use.go
  for kind in unit integration; do
    tag=integration
    if [[ $kind == unit ]]; then tag='!integration'; fi
    printf '//go:build %s\n\npackage variant\nimport "testing"\nfunc TestSameName(t *testing.T) {}\n' "$tag" >"app/variant/${kind}_test.go"
  done
  cat >probe <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ $1 == env ]]; then exec go "$@"; fi
if [[ $1 == list ]]; then
  go "$@"
  if [[ $* == *-test* && -n ${BROKEN:-} ]]; then echo "包枚举中断" >&2; exit 1; fi
  exit 0
fi
[[ $1 == test ]]
for arg; do
  if [[ $arg == -coverprofile=* ]]; then profile=${arg#*=}; echo "mode: atomic" >"$profile"; break; fi
done
if [[ $2 == -json ]]; then
  for pkg; do
    [[ $pkg == example.org/* ]] || continue
    name=TestA action=pass hit=1
    if [[ $pkg == example.org/app/pure && " $* " == *" -tags integration "* ]]; then
      case "$DIFFERENCE" in
        case) name=TestB ;;
        skip) action=skip ;;
        miss) hit=0 ;;
        empty) continue ;;
        fail) exit 1 ;;
      esac
    fi
    printf '{"Action":"run","Package":"%s","Test":"%s"}\n' "$pkg" "$name"
    printf '{"Action":"%s","Package":"%s","Test":"%s"}\n' "$action" "$pkg" "$name"
    printf '{"Action":"pass","Package":"%s"}\n' "$pkg"
    printf '%s/p.go:1.1,1.2 1 %s\n' "$pkg" "$hit" >>"$profile"
  done
  exit 0
fi
[[ $2 == "-p=$((GOMAXPROCS / IT_LANES))" && $9 == "-coverprofile=$profile" ]]
shift 9
printf '%s\n' "$@" >../"${PWD##*/}.args"
EOF
  chmod +x probe
  select_env() {
    env -i PATH="$goroot/bin:$PATH" HOME="$HOME" PWD="$PWD" GOTOOLCHAIN=local GOENV=off GOWORK="$PWD/go.work" \
      GOMAXPROCS=4 IT_LANES="${LANES:-2}" \
      GOCACHE="$work/cache" GO="$PWD/probe" TMPDIR="$work" BROKEN="${BROKEN:-}" GOFLAGS="${LOCAL_FLAGS:-}" \
      DIFFERENCE="${DIFFERENCE:-}" CACHE_DIR="$PWD/.cache" COVER_DIR="$PWD/.cache/cover" COVER_IT_DIR="$PWD/profiles" \
      PYTHONPATH="$PWD/scripts" python3 -B "$@"
  }
  run() {
    select_env -c 'from pathlib import Path; from integration import run; run(Path("host"))'
  }
  select_env scripts/integration-compare.py >scripts/integration-verified.txt
  diff -u <(printf '%s\n' app/external app/pure solo) <(awk '{print $2}' scripts/integration-verified.txt)
  for mismatch in case skip miss empty fail; do
    if DIFFERENCE=$mismatch select_env scripts/integration-compare.py >proposal 2>log || [[ -s proposal ]]; then
      echo "✗ 候选包出现 $mismatch 仍输出对照清单" >&2
      exit 1
    fi
  done
  for lanes in 1 2; do
    LANES=$lanes run
    diff -u <(printf '%s\n' ./bridge ./client ./mixed ./reader ./variant) app.args
    diff -u <(echo ./...) dep.args
    diff -u <(echo ./...) test.args
    # 模块只有一个纯测试包时仍需产生本轮覆盖率。
    diff -u <(echo ./...) solo.args
  done
  # 本机标签会让普通单测排除 TestTagged，集成标签下仍须执行。
  LOCAL_FLAGS=-tags=local run
  diff -u <(echo ./...) app.args
  rm app.args
  if BROKEN=1 run >log 2>&1 || [[ -e app.args || -e profiles ]]; then exit 1; fi
  grep -q 包枚举中断 log
  ln -s select "$work/selected"
  (cd "$work/selected" && run)
  diff -u <(printf '%s\n' ./bridge ./client ./mixed ./reader ./variant) app.args
  mkdir -p app/pure/testdata/fuzz/FuzzValue
  printf 'go test fuzz v1\nint(1)\n' >app/pure/testdata/fuzz/FuzzValue/extra
  run
  diff -u <(printf '%s\n' ./bridge ./client ./mixed ./pure ./reader ./variant) app.args
  mv app/pure/testdata saved-input
  mkdir app/new
  printf 'package fresh\nimport ("testing";"runtime";"path/filepath")\nfunc TestPath(t *testing.T) { _, p, _, _ := runtime.Caller(0); if filepath.IsAbs(p) { t.Fail() } }\n' >app/new/path_test.go
  run
  diff -u <(printf '%s\n' ./bridge ./client ./mixed ./new ./reader ./variant) app.args
  echo 'func TestChanged(t *testing.T) {}' >>app/pure/p_test.go
  run
  diff -u <(printf '%s\n' ./bridge ./client ./mixed ./new ./pure ./reader ./variant) app.args
  # 包内源码没变化，但传递依赖变了，未重新对照前不能移交。
  echo 'const Updated = true' >>dep/shared/shared.go
  run
  diff -u <(echo ./...) app.args
  echo 'package shared' >dep/shared/shared.go
  # 真实的 pure.test 包与 pure 的测试主包共享导入路径，不可丢失集成文件。
  mkdir app/pure.test
  echo 'package collision' >app/pure.test/p.go
  printf '//go:build integration\n\npackage collision\nimport "testing"\nfunc TestRequired(t *testing.T) { t.Fail() }\n' >app/pure.test/p_integration_test.go
  run
  diff -u <(echo ./...) app.args
  echo "✓ 纯包及外部单测去重，保留混合包、跨包覆盖和无测试包，枚举失败不发布"
)

HOLD=api fixture a >a/log 2>&3 &
first=$!
event 'a running'
HOLD=api fixture b SHARD=1/1 >b/log 2>&3 &
second=$!
event '等待本机全仓集成'
echo go >&4
wait "$first"
event 'b running'
echo go >&4
wait "$second"
diff -u a/calls b/calls
echo '✓ 不同工作树的全仓与 1/1 互斥，先后完成相同清单'

HOLD=api fixture a MODULES='services/data api pkg' >a/log 2>a/stop &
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
HOLD=api fixture b >b/log 2>&3 &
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
grep -q 'Error 3' log
diff -u <(printf 'api\npkg\n') a/calls
[[ ! -e $cover ]]
fixture a SHARD=2/3 >log
[[ -e $cover/pkg.out && ! -e $cover/api.out && ! -e $cover/services_data.out ]]
echo '✓ 无效选择和枚举错误在执行前阻断，测试失败不发布覆盖率，重试只发布本轮结果'

# 三个模块都停在测试中。两条通道只能收到两个开始事件，放行一个后才开始第三个。
export LANES=2 PACKAGES=4
: >a/calls
HOLD='api pkg services/data' fixture a >log 2>&3 &
first=$!
event 'a running'
event 'a running'
idle
echo go >&6
event 'a running api'
echo go >&4
echo go >&5
wait "$first"
[[ $(sort a/calls | paste -sd' ') == 'api pkg services/data' ]]
for module in api pkg services/data; do
  [[ $(<"$cover/${module//\//_}.out") == "$module" ]]
  [[ $(grep -A2 "^>> $module 通过，用时" log | tail -2 | paste -sd' ') == "$module 开始 $module 完成" ]]
done
echo '✓ 同时执行的模块不超过通道数，平分包并行度，输出按模块成段显示'

: >a/calls
HOLD='pkg services/data' FAIL_MODULE=pkg fixture a >log 2>/dev/null &
first=$!
event 'a running'
event 'a running'
echo go >&5
for ((i = 0; i < 200; i++)); do
  if grep -q '^>> pkg 失败' log; then break; fi
  sleep 0.05
done
grep -q '^>> pkg 失败' log
echo go >&6
if wait "$first"; then exit 1; fi
[[ $(sort a/calls | paste -sd' ') == 'pkg services/data' && ! -e $cover ]]
grep -q 'pkg 测试失败' log
grep -q '^>> services/data 通过' log
echo '✓ 失败后不开始新模块，等已开始的模块收尾，不发布覆盖率'

HOLD='pkg services/data' fixture a >log 2>/dev/null &
first=$!
event 'a running'
event 'a running'
kill -TERM "${line##* }"
if wait "$first"; then exit 1; fi
HOLD=services/data fixture b >b/log 2>&3 &
second=$!
event '等待本机全仓集成'
echo go >&5
idle
echo go >&6
event 'b running services/data'
echo go >&6
wait "$second"
unset LANES PACKAGES
echo '✓ 调度进程中断后，最后一个 Go 命令退出才释放全仓锁'

# 独占模块不能补上先空出的通道，等其余模块全部结束后用完整的包并行度执行。
LANES=2 PACKAGES=4 HOLD='api services/data services/iam' fixture d >log 2>&3 &
first=$!
event 'd running'
event 'd running'
echo go >&4
idle
echo go >&6
event 'd running services/iam'
echo go >&8
wait "$first"
[[ $(tail -1 d/calls) == services/iam && $(sort d/calls | uniq | wc -l) == 4 ]]
if LANES=2 PACKAGES=4 FAIL_MODULE=api fixture d >log 2>&1; then exit 1; fi
[[ $(grep -c services/iam d/calls) == 1 ]]
echo '✓ 独占模块最后单独执行，其余模块失败时不开始'

# 两份日志都超过管道容量。停在显示失败日志的中途，空出的通道不能开始第三个模块。
mkfifo slow
exec 7<>slow
: >a/calls
LANES=2 PACKAGES=4 HOLD='pkg services/data' BULK='pkg services/data' FAIL_MODULE=pkg fixture a >slow 2>/dev/null &
first=$!
event 'a running'
event 'a running'
echo go >&6
skip_to() {
  while read -r -t 15 line <&7 && [[ $line != "$1"* ]]; do :; done
  [[ $line == "$1"* ]]
}
skip_to '>> services/data 通过'
echo go >&5
# 调度器收到 pkg 的退出码后才恢复读取，否则空出的通道可以正常开始 api。
while kill -0 "$(<a/pid.pkg)" 2>/dev/null; do sleep 0.05; done
idle
skip_to '>> pkg 失败'
idle
cat <&7 >log &
reader=$!
if wait "$first"; then exit 1; fi
kill "$reader"
[[ $(sort a/calls | paste -sd' ') == 'pkg services/data' ]]
echo '✓ 输出受阻时失败仍立即生效'

: >a/calls
LANES=2 PACKAGES=4 HOLD='pkg services/data' fixture a >log 2>&3 &
first=$!
event 'a running'
event 'a running'
kill -INT "${line##* }"
event '已中断'
echo go >&5
echo go >&6
if wait "$first"; then exit 1; fi
[[ $(sort a/calls | paste -sd' ') == 'pkg services/data' && ! -e $cover ]]
while read -r -t 0.2 line <&3; do :; done

LANES=2 PACKAGES=4 HOLD='pkg services/data' fixture a >log 2>&3 &
first=$!
event 'a running'
event 'a running'
driver=${line##* }
kill -INT "$driver"
event '已中断'
kill -INT "$driver"
# 两个模块仍停在测试中，调度器应已退出。
if wait "$first"; then exit 1; fi
kill -0 "$(<a/pid.pkg)"
echo go >&5
echo go >&6
while read -r -t 0.2 line <&3; do :; done
echo '✓ 中断后提示并等待已开始的模块，不再开始新模块，再次中断立即退出'

HOLD=pkg fixture a MODULES='api pkg' >log 2>&3 &
first=$!
event 'a running pkg'
grep -q 'pkg 开始' log
echo go >&5
wait "$first"
echo '✓ 单通道直接输出，模块结束前即可看到'

for lanes in 1 2; do
  if LANES=$lanes PACKAGES=$((8 / lanes)) NO_PROFILE=pkg fixture a >log 2>&1; then exit 1; fi
  grep -q 'pkg 没有生成集成覆盖率' log
  if grep -q '已中断' log || [[ -e $cover ]]; then exit 1; fi
done
# 只选一个模块时使用全部包并行度。
LANES=4 PACKAGES=8 fixture a MODULES=pkg >log
for lanes in 0 -1 x; do
  if fixture a IT_LANES=$lanes >log 2>&1; then exit 1; fi
  grep -q '正整数' log
  [[ -s $cover/pkg.out ]]
done
PYTHONPATH="$root/scripts" python3 -B - <<'EOF'
import os
import integration
for cores, total, count, want in (
        (12, "", 23, (3, 4)), (12, "", 1, (1, 12)), (12, "", 2, (2, 6)), (4, "", 23, (1, 4)), (2, "", 8, (1, 2)),
        (32, "", 23, (4, 8)), (12, "6", 23, (3, 2)), (12, "5", 23, (2, 2)), (12, "3", 23, (1, 3)),
        (12, "1", 23, (1, 1)), (12, "0", 23, (3, 4)), (12, "x", 23, (3, 4))):
    os.environ.pop("IT_LANES", None)
    os.environ["GOMAXPROCS"] = total
    integration.cpus = lambda: cores
    got = integration.capacity(count)
    assert got == want, (cores, total, count, got, want)
    assert got[0] * got[1] <= (int(total) if total.isdigit() and int(total) else cores)
os.environ["GOMAXPROCS"] = ""
integration.cpus = lambda: 12
assert integration.plan(["api", "services/iam", "services/data"]) == [
    (["services/data", "api"], 2, 6), (["services/iam"], 1, 12)]
assert integration.plan(["services/iam"]) == [(["services/iam"], 1, 12)]
integration.cpus = lambda: 4
assert integration.plan(["api", "services/iam", "services/data"]) == [(["api", "services/iam", "services/data"], 1, 4)]
EOF
echo '✓ 缺少覆盖率时失败，无效参数保留旧结果，默认并行度不超过设定总量'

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

# 单元结果未命中第 2 行。仅当真实 diffcover 取得同一份源码的集成命中时才能通过。
mkdir -p c/{api,pkg,services/data,scripts,tools,.cache/cover,.cache/tools/bin}
mkdir -p c/{apps/simulator/assets,services/iam/internal/data/catalog,api/gen/openapi}
unset GITHUB_ACTIONS_FIXTURE
cp "$root/Makefile" c/
cp "$root/scripts/integration.py" c/scripts/
touch c/scripts/integration-verified.txt
touch c/tools/go.mod c/tools/go.sum
cp "$root/.cache/tools/bin/diffcover" c/.cache/tools/bin/
printf 'mode: atomic\nexample.org/repo/pkg/value.go:2.16,2.28 1 0\n' >c/.cache/cover/workspace.out
source_value() {
  printf 'package pkg\nfunc V() int { return %d }\n' "$1" >c/pkg/value.go
}
gate() {
  env -i PATH="$PATH" WORK="$work" GITHUB_ACTIONS="${GITHUB_ACTIONS_FIXTURE:-}" \
    make --no-print-directory -C c GO="$work/go" BASE=main MODULE_ROOT=example.org/repo cover-diff "$@"
}
must_fail() {
  local want=$1
  shift
  if "$@" >log 2>&1 || ! grep -Fq "$want" log; then
    cat log >&2
    echo "✗ 应当失败并报告 $want" >&2
    exit 1
  fi
}
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
git -C c init -q -b main
source_value 0
git -C c add pkg/value.go
git -C c -c user.name=test -c user.email=test@example.com commit -q -m base
source_value 1
fixture c MODULES=pkg >log
cover=c/.cache/cover-integration
echo local >c/services/iam/internal/data/catalog/local.yaml
gate >log
for asset in api/gen/openapi/example.json apps/simulator/assets/raw4.js services/iam/internal/data/catalog/menus.yaml; do
  echo changed >"c/$asset"
  if gate >log 2>&1 || ! grep -Fq '0/1' log; then
    echo "✗ 内嵌文件变动未阻断旧覆盖率 $asset"
    failed=1
  fi
  rm "c/$asset"
done

if fixture c MODULES=pkg COVER_IT_DIR=.cache/cover >log 2>&1; then
  source_value 2
  gate COVER_IT_DIR=.cache/cover
  echo '✗ 集成覆盖率不得覆盖单测目录'
  exit 1
fi
grep -Fq '单元覆盖率' log
[[ -s c/.cache/cover/workspace.out && ! -e c/.cache/cover/pkg.out ]]
ln -s .cache c/alias
for dest in alias/cover .cache/cover-incremental tmp/../.cache/cover .cache/cover/nested; do
  must_fail '单元覆盖率' fixture c MODULES=pkg COVER_IT_DIR="$dest"
done
must_fail '单元覆盖率' fixture c MODULES=pkg COVER_DIR=tmp/unit COVER_IT_DIR=tmp/unit
must_fail '单元覆盖率' gate COVER_DIR=tmp/../.cache/cover-integration
must_fail '未找到覆盖率文件' gate COVER_DIR=tmp/missing
mkdir c/tmp/mixed
cp c/.cache/cover/workspace.out "$cover"/pkg.out* c/tmp/mixed/
must_fail '混入' gate COVER_DIR=tmp/mixed
must_fail '已有单元覆盖率' fixture c MODULES=pkg COVER_IT_DIR=tmp/mixed
[[ -s c/tmp/mixed/workspace.out ]]
if ((failed)); then exit 1; fi
echo '✓ 验证已嵌入的资源，拒绝单测和集成目录重叠或混用'

mv "$cover/pkg.out.sha256" c/tmp/
must_fail '0/1' gate
grep -Fq '缺少源码摘要' log
mv c/tmp/pkg.out.sha256 "$cover/"
echo changed >c/README.md
gate SUMMARY=tmp/summary.md >log
grep -Fq '1/1' log
grep -Fq '100.00%' c/tmp/summary.md
source_value 2
must_fail '0/1' gate
grep -Fq '源码' log
source_value 1
gate >log
echo 'package api' >c/api/new_test.go
must_fail '0/1' gate
echo '✓ 同行替换和跨模块新增测试会使旧集成命中失效，文档修改和内容恢复不影响已有结果'

HOLD=api fixture c MODULES=api >log 2>&3 &
running=$!
event 'c running'
mv c/pkg/value.go c/tmp/before.bak
source_value 2
source_value 1
echo go >&4
if wait "$running" || [[ -e $cover ]]; then
  echo '✗ 不应发布执行期间源码改变又恢复的结果'
  exit 1
fi
event '源码'
must_fail '0/1' gate
echo '✓ 运行中改回代码仍阻止发布，之后只按单元结果判定'

mkdir -p "$cover"
for i in 1 2 3; do
  fixture c SHARD="$i/3" COVER_IT_DIR="tmp/$i" >log
  cp "c/tmp/$i/"* "$cover/"
done
GITHUB_ACTIONS_FIXTURE=true gate >log
grep -Fq '1/1' log
GITHUB_ACTIONS_FIXTURE=true must_fail '缺少' gate COVER_IT_DIR=tmp/2
GITHUB_ACTIONS_FIXTURE=true must_fail '缺少' gate COVER_IT_DIR=tmp/missing
source_value 2
GITHUB_ACTIONS_FIXTURE=true must_fail '源码' gate
source_value 1
mv "$cover/pkg.out" c/tmp/
must_fail '缺少' gate
mv c/tmp/pkg.out "$cover/"
mv "$cover/pkg.out.sha256" c/tmp/
must_fail '缺少' gate
cp "$cover/api.out.sha256" "$cover/pkg.out.sha256"
must_fail '摘要无效' gate
mv c/tmp/pkg.out.sha256 "$cover/"
echo '✓ 三分片合并采用全部模块，拒绝缺少分片、源码不符和部分结果'

mv c/.cache/tools/bin/diffcover c/.cache/tools/bin/real
cat >c/.cache/tools/bin/diffcover <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ -e tmp/edit ]]; then
  mv api/new_test.go tmp/original.bak
  printf 'package api\n// changed\n' >api/new_test.go
  if [[ -e tmp/restore ]]; then cp tmp/original.bak api/new_test.go; fi
  exec .cache/tools/bin/real "$@"
fi
# 门禁收到清单后、实际读取文件前，用完全合法但字节不同的命中替换结果。
printf 'mode: atomic\nexample.org/repo/pkg/value.go:2.16,2.28 1 9\n' >tmp/late.out
mv tmp/late.out .cache/cover-integration/pkg.out
exec .cache/tools/bin/real "$@"
EOF
chmod +x c/.cache/tools/bin/diffcover
touch c/tmp/edit
must_fail '合并集成覆盖率期间源码发生变化' gate SUMMARY=tmp/invalid.md
if [[ -e c/tmp/invalid.md ]]; then
  echo '✗ 合并期间改变源码时不应发布成功摘要'
  exit 1
fi
echo 'package api' >c/api/new_test.go
touch c/tmp/restore
must_fail '合并集成覆盖率期间源码发生变化' gate SUMMARY=tmp/invalid.md
[[ ! -e c/tmp/invalid.md ]]
rm c/tmp/edit c/tmp/restore
must_fail '摘要' gate
echo '✓ 合并时替换源码或覆盖率文件都不能发布成功报告'
