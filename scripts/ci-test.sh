#!/usr/bin/env bash
# 用真实 Makefile 和隔离的工具替身检查测试调度，不访问工作区的覆盖率文件。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/ci-test.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
cp Makefile "$work/"
cd "$work"
mkdir -p pkg sdk/device-go tools/actionlint third_party/mochi-mqtt .cache/cover .cache/tools/bin scripts
touch tools/{,actionlint/}go.{mod,sum} .cache/tools/bin/.stamp .cache/cover/stale.out
# 隔离外层 make 的路径与变量覆盖，避免清理到真实的覆盖率目录。
unset FAIL_LIST FAIL_TEST
fixture_make() {
  env -i PATH="$PWD/.cache/tools/bin:$PATH" FIXTURE="$PWD" FAIL_LIST="${FAIL_LIST:-}" \
    FAIL_TEST="${FAIL_TEST:-}" make "$@"
}
cat >.cache/tools/bin/go <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ $1 == env && $2 == GOVERSION ]]; then echo go1.27.5; exit 0; fi
if [[ $1 == list ]]; then
  echo "$FIXTURE/pkg"
  if [[ -n ${FAIL_LIST:-} ]]; then echo '模拟模块枚举中途失败' >&2; exit 99; fi
  echo "$FIXTURE/sdk/device-go"
  echo listed >>"$FIXTURE/calls"
  exit 0
fi
[[ $1 == test && $TMPDIR == "$FIXTURE/tmp/gotest" && -d $TMPDIR ]]
echo "$*" >>"$FIXTURE/tests"
group=${PWD#"$FIXTURE"}
if [[ $FAIL_TEST == "${group:-/}" ]]; then echo '模拟测试失败' >&2; exit 1; fi
for arg; do
  if [[ $arg == -coverprofile=* ]]; then echo ran >"${arg#*=}"; fi
done
EOF
cat >.cache/tools/bin/covercheck <<'EOF'
#!/usr/bin/env bash
set -eu
while [[ $1 != -dir ]]; do shift; done
[[ ! -e $2/stale.out ]]
for name in workspace sdk_device-go tools; do
  grep -qx ran "$2/$name.out"
done
echo "${0##*/} ${2##*/}" >>checked
EOF
cp .cache/tools/bin/{covercheck,diffcover}
# 递归 make 只替换不依赖测试结果的检查，保留真实的测试和门禁调度。
cat >.cache/tools/bin/submake <<'EOF'
#!/usr/bin/env bash
set -eu
args=()
for arg; do
  case "$arg" in
    docs-lint|lint|test-scripts-local|secrets) echo "$arg" >>checks ;;
    *) args+=("$arg") ;;
  esac
done
exec make "${args[@]}"
EOF
chmod +x .cache/tools/bin/{go,covercheck,diffcover,submake}

failed=0
if FAIL_LIST=1 fixture_make test >log 2>&1 || ! grep -q '模拟模块枚举中途失败' log; then
  echo '✗ 模块枚举失败时必须保留原始错误并阻断测试'
  failed=1
fi
for target in test-cover-init test-workspace test-sdk-tools ci-unit; do
  if fixture_make "$target" >log 2>&1; then
    echo "✗ 不应直接调用内部目标 $target"
    failed=1
  fi
done
: >calls
if ! fixture_make -j4 cover-check cover-diff test >log 2>&1 ||
    [[ $(<calls) != listed ]] || ! grep -qx 'covercheck cover' checked || ! grep -qx 'diffcover cover' checked; then
  cat log >&2
  echo '✗ 应当只枚举一次模块，且两个覆盖率门禁必须等全部测试结束'
  failed=1
fi
: >checked
if FAIL_TEST=/sdk/device-go fixture_make -j4 CI_RUN=ci cover-check cover-diff ci-unit >log 2>&1 ||
    ! grep -q '不能与 ci-unit 混用' log || [[ -s checked ]]; then
  echo '✗ 内部调度目标不能与门禁并行读取旧覆盖率'
  failed=1
fi
for mode in ci ci-incremental; do
  dir=cover
  shuffle=3
  count=4
  if [[ $mode == ci-incremental ]]; then
    dir=cover-incremental
    shuffle=0
    count=0
    touch .cache/cover/full-only
  fi
  mkdir -p ".cache/$dir"
  touch ".cache/$dir/stale.out"
  : >tests
  : >checks
  : >checked
  if ! fixture_make "$mode" MAKE=submake >log 2>&1 ||
      [[ $(wc -l <tests) != 4 || $(grep -c '^test -race ' tests) != 4 ||
         $(grep -c -- '-shuffle=on' tests) != "$shuffle" || $(grep -c -- '-count=1' tests) != "$count" ||
         $(grep -c -- "-covermode=atomic .*\.cache/$dir/" tests) != 3 || $(grep -Fc -- '-coverpkg=./...' tests) != 1 ]] ||
      ! diff -u <(printf '%s\n' docs-lint lint secrets test-scripts-local) <(LC_ALL=C sort checks) ||
      ! diff -u <(printf '%s\n' "covercheck $dir" "diffcover $dir") <(LC_ALL=C sort checked); then
    cat log tests >&2
    echo "✗ $mode 检查范围、Go 测试参数或覆盖率目录有误"
    failed=1
  fi
done
[[ -e .cache/cover/full-only ]] || { echo '✗ 增量检查清理了完整测试结果'; failed=1; }
for group in / /tools /sdk/device-go /third_party/mochi-mqtt; do
  : >checked
  if FAIL_TEST=$group fixture_make ci-incremental MAKE=submake >log 2>&1 ||
      ! grep -q '模拟测试失败' log || [[ -s checked ]]; then
    echo "✗ $group 测试失败时应阻断增量覆盖率门禁"
    failed=1
  fi
done
if ((failed)); then exit 1; fi
echo '✓ 模块枚举、全量与增量测试参数、失败传播和覆盖率隔离'
