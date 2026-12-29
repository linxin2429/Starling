#!/usr/bin/env bash
# 用真实 Makefile 和隔离的工具替身检查测试调度，不访问工作区的覆盖率文件。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/ci-test.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
cp Makefile "$work/"
cd "$work"
mkdir -p pkg sdk/device-go tools/actionlint .cache/cover .cache/tools/bin scripts
touch tools/{,actionlint/}go.{mod,sum} .cache/tools/bin/.stamp .cache/cover/stale.out
# 隔离外层 make 的路径与变量覆盖，避免清理到真实的覆盖率目录。
unset FAIL_LIST
fixture_make() {
  env -i PATH="$PWD/.cache/tools/bin:$PATH" FIXTURE="$PWD" FAIL_LIST="${FAIL_LIST:-}" make "$@"
}
cat >.cache/tools/bin/go <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ $1 == list ]]; then
  echo "$FIXTURE/pkg"
  if [[ -n ${FAIL_LIST:-} ]]; then echo '模拟模块枚举中途失败' >&2; exit 99; fi
  echo "$FIXTURE/sdk/device-go"
  echo listed >>"$FIXTURE/calls"
  exit 0
fi
[[ $1 == test && $TMPDIR == "$FIXTURE/tmp/gotest" && -d $TMPDIR ]]
for arg; do
  if [[ $arg == -coverprofile=* ]]; then echo ran >"${arg#*=}"; fi
done
EOF
cat >.cache/tools/bin/covercheck <<'EOF'
#!/usr/bin/env bash
set -eu
[[ ! -e .cache/cover/stale.out ]]
for name in workspace sdk_device-go tools; do
  grep -qx ran ".cache/cover/$name.out"
done
echo "${0##*/}" >>checked
EOF
cp .cache/tools/bin/{covercheck,diffcover}
chmod +x .cache/tools/bin/{go,covercheck,diffcover}

failed=0
if FAIL_LIST=1 fixture_make test >log 2>&1 || ! grep -q '模拟模块枚举中途失败' log; then
  echo '✗ 模块枚举失败时必须保留原始错误并阻断测试'
  failed=1
fi
for target in test-cover-init test-workspace test-sdk-tools; do
  if fixture_make "$target" >log 2>&1; then
    echo "✗ 直接调用 $target 会丢失其他组的覆盖率"
    failed=1
  fi
done
: >calls
if ! fixture_make -j4 cover-check cover-diff test >log 2>&1 ||
    [[ $(<calls) != listed ]] || ! grep -qx covercheck checked || ! grep -qx diffcover checked; then
  cat log >&2
  echo '✗ 应当只枚举一次模块，且两个覆盖率门禁必须等全部测试结束'
  failed=1
fi
if ((failed)); then exit 1; fi
echo '✓ 模块枚举、测试分组与覆盖率门禁顺序'
