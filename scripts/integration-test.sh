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
  if [[ $PWD == "$WORK/c" ]]; then printf '%s\n' "$PWD"/{apps/simulator,services/iam}; fi
  if [[ -n ${BAD_LIST:-} ]]; then echo '枚举中断' >&2; exit 1; fi
  exit 0
fi
tree=${PWD#"$WORK/"}
module=${tree#*/}
tree=${tree%%/*}
[[ $* == 'test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile='*' ./...' ]]
[[ $TMPDIR == "$WORK/$tree/tmp/gotest" && -d $TMPDIR ]]
for arg; do
  if [[ $arg == -coverprofile=* ]]; then
    if [[ $tree == c ]]; then
      printf 'mode: atomic\nexample.org/repo/%s/value.go:2.16,2.28 1 1\n' "$module" >"${arg#*=}"
    else
      echo "$module" >"${arg#*=}"
    fi
  fi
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

# 单元结果未命中第 2 行。仅当真实 diffcover 取得同一份源码的集成命中时才能通过。
mkdir -p c/{api,pkg,services/data,scripts,tools,.cache/cover,.cache/tools/bin}
mkdir -p c/{apps/simulator/assets,services/iam/internal/data/catalog,api/gen/openapi}
unset GITHUB_ACTIONS_FIXTURE
cp "$root/Makefile" c/
cp "$root/scripts/integration.py" c/scripts/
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

HOLD=1 fixture c MODULES=api >log 2>&3 &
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
