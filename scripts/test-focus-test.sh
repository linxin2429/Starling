#!/usr/bin/env bash
# 用真实 Git 差异与 Go 包清单选包。命令替身控制异常结果，最后实跑一包验证参数隔离。
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
toolchain=$(cd "$root" && go env GOVERSION)
mkdir -p "$root/tmp"
work=$(mktemp -d "$root/tmp/test-focus.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
cd "$work"
git init -q -b main
git config user.name test
git config user.email test@example.invalid
git config commit.gpgsign false
cp "$root/Makefile" .
ln -s "$root/scripts" scripts
mkdir -p pkg/{a,b,c,d} tools/cmd/tool .cache/{cover,cover-incremental,cover-integration}
for dir in .cache/cover*; do echo old >"$dir/saved.out"; done
printf 'go 1.21\nuse ./pkg\n' >go.work
for module in pkg tools; do printf 'module local/%s\ngo 1.21\n' "$module" >"$module/go.mod"; done
for dir in pkg/{a,b,c,d} tools/cmd/tool; do
  echo 'package demo' >"$dir/code.go"
  echo 'package demo_test' >"$dir/code_test.go"
done
git add .
git commit -qm initial
git checkout -qb topic

cat >driver <<'EOF'
set -eu
if [[ $1 == list ]]; then
  if [[ $CASE == partial ]]; then go "$@" | sed -n '1p'; exit 0; fi
  go "$@"
  if [[ $CASE == list ]]; then echo '枚举中途失败' >&2; exit 13; fi
  exit 0
fi
[[ $1 == test && " $* " == *" -race "* && " $* " == *" -count=1 "* ]]
[[ " $* " == *" -shuffle=on "* && " $* " == *" -json "* ]]
[[ $GOFLAGS == -trimpath && $* != *-coverprofile* && $* != *-tags=* ]]
[[ $TMPDIR == "$FIXTURE/tmp/gotest" && -d $TMPDIR ]]
if [[ $CASE == timeout ]]; then
  echo '{"Action":"run","Test":"TestHang"}'
  echo '{"Action":"output","Test":"TestHang","Output":"panic: test timed out after 1s\n"}'
  echo '{"Action":"fail"}'
  exit 1
fi
for dir; do
  if [[ $dir != ./* ]]; then continue; fi
  if [[ $PWD == "$FIXTURE/tools" ]]; then
    [[ $GOWORK == off ]]
    path=tools/${dir#./}
  else
    path=${dir#./}
  fi
  echo "$path" >>"$FIXTURE/calls"
  if [[ $CASE == fail ]]; then echo '原始失败原因' >&2; exit 17; fi
  if [[ $CASE != empty || $path != pkg/b ]]; then
    echo "{\"Action\":\"run\",\"Package\":\"local/$path\",\"Test\":\"TestX\"}"
    if [[ $CASE == skip || $CASE == pass ]]; then
      echo "{\"Action\":\"run\",\"Package\":\"local/$path\",\"Test\":\"TestX/group\"}"
      echo "{\"Action\":\"run\",\"Package\":\"local/$path\",\"Test\":\"TestX/group/leaf\"}"
      echo "{\"Action\":\"$CASE\",\"Package\":\"local/$path\",\"Test\":\"TestX/group/leaf\"}"
      echo "{\"Action\":\"pass\",\"Package\":\"local/$path\",\"Test\":\"TestX/group\"}"
    fi
    echo "{\"Action\":\"pass\",\"Package\":\"local/$path\",\"Test\":\"TestX\"}"
  fi
  echo "{\"Action\":\"pass\",\"Package\":\"local/$path\",\"Elapsed\":0.1}"
done
EOF
focus() {
  env -i PATH="$PATH" HOME="$HOME" GOENV=off GOTOOLCHAIN=local GOCACHE="$work/cache" \
    GITHUB_ACTIONS=true FIXTURE="$work" CASE="${CASE:-}" ${AMBIENT:+"$AMBIENT"} \
    make --no-print-directory test-focus GO="bash $work/driver" "$@"
}
accept() { focus "$@" >log 2>&1 || { cat log; exit 1; }; }
reject() {
  local expected=$1
  shift
  if focus "$@" >log 2>&1 || ! grep -q "$expected" log; then cat log; exit 1; fi
}

reject '没有.*Go' BASE=HEAD
reject '检查 BASE' BASE=missing
echo '// topic' >>pkg/a/code.go
git add pkg/a
git commit -qm topic
echo '// index' >>pkg/b/code.go
git add pkg/b
echo 'package demo' >pkg/b/code.go
echo 'package demo' >pkg/c/new.go
echo 'package demo' >pkg/c/second.go
echo '// worktree' >>tools/cmd/tool/code.go
touch $'unrelated\nfile.go.txt'
accept
diff -u <(printf '%s\n' pkg/a pkg/b pkg/c tools/cmd/tool) calls
echo '✓ 分支、暂存后反向修改、未跟踪与独立工具按包去重'

: >calls
accept PACKAGES='./pkg/d pkg/d'
diff -u <(echo pkg/d) calls
AMBIENT=PACKAGES=pkg/a reject '请清除环境'
for pattern in '' '../pkg' 'pkg/...' 'pkg/missing'; do
  if focus PACKAGES="$pattern" >log 2>&1; then cat log; exit 1; fi
done
printf '//go:build integration\n\npackage demo\n' >pkg/a/only_test.go
reject 'only_test.go'
rm pkg/a/only_test.go
git rm -qr pkg/d
if focus >log 2>&1; then cat log; exit 1; fi
echo '✓ 可显式选包，拒绝无效目录、被构建约束排除的改动和整包删除'

: >calls
CASE=list reject '枚举中途失败' PACKAGES=pkg/a
CASE=partial reject '未枚举到.*pkg/b' PACKAGES='pkg/a pkg/b'
[[ ! -s calls ]]
CASE=empty reject '未运行.*pkg/b' PACKAGES='pkg/a pkg/b'
CASE=skip reject '未运行.*pkg/a' PACKAGES=pkg/a
CASE=pass accept PACKAGES=pkg/a
CASE=fail reject '原始失败原因' PACKAGES=pkg/a
CASE=timeout reject 'panic: test timed out' PACKAGES=pkg/a
AMBIENT=GOFLAGS=-skip=TestX accept PACKAGES=pkg/a
for dir in .cache/cover*; do grep -qx old "$dir/saved.out"; done
echo '✓ 保留部分枚举后失败、无实际用例及测试失败，不改动覆盖率'

# 真实编译一个包，验证清空环境变量后仍会生效的 go env -w 配置。
mkdir pkg/flags
cat >pkg/flags/flags_test.go <<'EOF'
package flags
import "testing"
func TestVisible(t *testing.T) {}
func TestHidden(t *testing.T) { t.Fatal("应当运行未被过滤的测试") }
EOF
printf 'GOFLAGS=-run=TestVisible -trace=%s/trace\n' "$work" >go.env
echo old >trace
if (
  unset MAKEFLAGS MAKEOVERRIDES MFLAGS GNUMAKEFLAGS GO GOFLAGS PACKAGES GOWORK
  GOENV="$work/go.env" GOTOOLCHAIN="$toolchain" make test-focus PACKAGES=pkg/flags
) >log 2>&1 || ! grep -q '应当运行未被过滤的测试' log || ! grep -qx old trace; then
  cat log
  exit 1
fi
echo '✓ 真实 Go 命令忽略本机筛选与跟踪参数，留下原始失败原因且保留原文件'
