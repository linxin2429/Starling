#!/usr/bin/env bash
# 用真实 Git 差异核对选包，替身记录 golangci-lint 收到的目录并控制退出码。
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/tmp"
work=$(mktemp -d "$root/tmp/lint-focus.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
cd "$work"
git init -q -b main
git config user.name test
git config user.email test@example.invalid
git config commit.gpgsign false
mkdir -p bin pkg/{a,b,c,d,e,helm,integration} api/gen/x third_party/fork tools/cmd/tool
cp "$root/.golangci.yml" .
printf 'go 1.21\nuse ./pkg\n' >go.work
for module in pkg tools; do printf 'module local/%s\ngo 1.21\n' "$module" >"$module/go.mod"; done
for tag in helm integration; do printf '//go:build %s\n\npackage demo\n' "$tag" >"pkg/$tag/code_test.go"; done
cat >bin/golangci-lint <<'EOS'
#!/usr/bin/env bash
[[ $1 == run && $2 == --allow-parallel-runners ]] || exit 9
echo "${PWD##*/} ${GOWORK:-} ${*:3}" >>"$FIXTURE/calls"
[[ $PWD != "$FIXTURE" ]] || exit "${CODE:-0}"
EOS
chmod +x bin/golangci-lint
for dir in pkg/{a,b,c,d,e} api/gen/x third_party/fork tools/cmd/tool; do echo 'package demo' >"$dir/code.go"; done
echo bin >.gitignore
git add .
git commit -qm initial
git checkout -qb topic
export FIXTURE=$work BASE=main
unset GOWORK
focus() {
  : >calls
  PATH="$work/bin:$PATH" node "$root/scripts/lint-focus.mjs" "$@" >log 2>&1
}
expect() { diff -u <(printf '%s\n' "$@") calls || { cat log; exit 1; }; }
here=${work##*/}

focus
[[ ! -s calls ]] && grep -q '没有需要' log
echo '// 分支' >>pkg/a/code.go
echo '// 生成' >>api/gen/x/code.go
echo '// 上游' >>third_party/fork/code.go
git rm -qr pkg/e
git commit -qam topic
echo '// 暂存' | tee -a pkg/b/code.go tools/cmd/tool/code.go >/dev/null
git add pkg/b tools
echo '// 未暂存' >>pkg/c/code.go
echo 'package demo' >pkg/d/new.go
echo '说明' >pkg/d/README.md
focus
expect "$here  ./pkg/a ./pkg/b ./pkg/c ./pkg/d" 'tools off ./cmd/tool'
focus --staged
expect "$here  ./pkg/b" 'tools off ./cmd/tool'
echo '✓ 按分支、暂存和工作区差异选包，跳过生成代码、上游 fork 和已删除的包，提交时按暂存的文件选包'

if CODE=3 focus --staged; then cat log; exit 1; fi
expect "$here  ./pkg/b" 'tools off ./cmd/tool'
grep -q '退出码 3' log

git commit -qam next
echo '// 改动' | tee -a pkg/helm/code_test.go pkg/integration/code_test.go >/dev/null
BASE=HEAD focus
# pkg/d 仍有未跟踪的文件。
expect "$here  ./pkg/d ./pkg/integration" "$here  --build-tags helm ./pkg/helm"
printf '//go:build helm && linux\n\npackage demo\n' >pkg/helm/code_test.go
if BASE=HEAD focus; then cat log; exit 1; fi
grep -q 'pkg/helm.*无法确定构建标签' log
echo '// 改动' >pkg/helm/code_test.go
echo 'package demo' >>pkg/helm/code_test.go
echo '✓ 默认标签下没有文件的包改用自己的构建标签，无法确定时报错'

rm bin/golangci-lint
if PATH="$work/bin:$(dirname "$(command -v node)"):$(dirname "$(command -v go)"):/usr/bin:/bin" node "$root/scripts/lint-focus.mjs" >log 2>&1; then cat log; exit 1; fi
grep -q ENOENT log
if BASE=missing focus; then cat log; exit 1; fi
grep -q '检查 BASE' log
echo '✓ 任一组失败、缺少工具或基线错误都返回非零，其余包仍会检查'
