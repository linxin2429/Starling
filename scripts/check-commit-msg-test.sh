#!/usr/bin/env bash
# check-commit-msg.sh 与 check-commits.sh 的自测（make test-scripts）。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/tmp"
WORK="$(mktemp -d "$ROOT/tmp/check-commit-msg-test.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

passed=0
failed=0

# expect <期望结果：pass 或错误信息中应出现的文字> <用例名> <命令...>
expect() {
  local want="$1" name="$2" out ok=false
  shift 2
  if out=$("$@" 2>&1); then
    [[ "$want" == pass ]] && ok=true
  elif [[ "$want" != pass && "$out" == *"$want"* ]]; then
    ok=true
  fi
  if $ok; then
    passed=$((passed + 1))
    echo "  ✓ $name"
  else
    failed=$((failed + 1))
    echo "  ✗ $name（期望 $want）"
    sed 's/^/      /' <<<"$out"
  fi
}

# check <提交信息> [选项...]
check() {
  local msg="$1"
  shift
  printf '%s\n' "$msg" >"$WORK/msg"
  "$ROOT/scripts/check-commit-msg.sh" "$@" "$WORK/msg"
}

header='feat(device): support bulk device import'
background='背景：设备只能逐个创建，批量开通耗时过长。'
changes='改动：
- service：新增 ImportDevices，单次最多 1000 台
- data：按 100 台一批写入，失败时整批回滚'
verification='验证：make ci 通过；新增 6 个用例'
body="$background

$changes

$verification"
refs='Refs: docs/0012-add-device-import.md, ADR-0008'
trailer='Co-Authored-By: Test <test@example.invalid>'

echo ">> check-commit-msg.sh 自测"
expect pass "完整的提交信息" check "$header

$body

$refs
$trailer"
expect pass "带「影响：」一节，标签独占一行" check "$header

背景：
设备只能逐个创建。

$changes

影响：新增权限码 device:device:import。

$verification

$refs"
expect pass "忽略注释行与 git commit -v 附带的 diff" check "$header

$body

$refs
# Please enter the commit message for your changes.
# ------------------------ >8 ------------------------
diff --git a/x b/x"
expect pass "破坏性变更" check "feat(api)!: remove secret from device detail

$body

$refs
BREAKING CHANGE: Device.secret 字段已删除，改用 GetDeviceSecret"
expect pass "撤销提交" check "revert(device): remove bulk device import

$body

$refs"
expect pass "合并提交不校验" check "Merge branch 'main' into feat/x"
expect pass "fixup 提交不校验" check "fixup! $header"

expect "header 只能使用英文" "header 含中文" check "feat(device): 支持批量导入

$body

$refs"
expect "header 只能使用英文" "header 含全角标点" check "$header，v2

$body

$refs"
expect "type-enum" "type 不在允许范围内" check "style(device): reformat import code

$body

$refs"
expect "scope-min-length" "缺少 scope" check "feat: support bulk device import

$body

$refs"
expect "scope-charset" "多个 scope" check "feat(device,product): support bulk import

$body

$refs"
expect "description-full-stop" "header 以句号结尾" check "$header.

$body

$refs"
expect "header-max-length" "header 过长" check "$header $(printf 'x%.0s' {1..80})

$body

$refs"
expect "✗" "git revert 默认生成的提交信息" check "Revert \"$header\"

This reverts commit 0123456789abcdef."
expect "「背景：」" "只有 header" check "$header"
expect "「背景：」" "缺少背景" check "$header

$changes

$verification

$refs"
expect "「改动：」" "改动没有逐条列出" check "$header

$background

改动：支持批量导入

$verification

$refs"
expect "「验证：」" "验证内容为空，不把脚注当作内容" check "$header

$background

$changes

验证：

$refs"
expect "脚注缺少改动记录" "缺少 Refs" check "$header

$body

$trailer"
expect "破坏性变更" "只有 ! 没有 BREAKING CHANGE" check "feat(api)!: remove secret from device detail

$body

$refs"
expect "破坏性变更" "只有 BREAKING CHANGE 没有 !" check "feat(api): remove secret from device detail

$body

$refs
BREAKING CHANGE: Device.secret 字段已删除"
expect "提交信息为空" "空提交信息" check ""
expect "用法" "缺少参数" "$ROOT/scripts/check-commit-msg.sh"

bump='build(deps): bump the golang-x group across 12 directories with 3 updates'
expect pass "--header-only 不要求正文" check "$bump

Bumps the golang-x group." --header-only
expect "header 只能使用英文" "--header-only 仍校验 header" check "build(deps): 升级依赖" --header-only

echo ">> check-commits.sh 自测"
REPO="$WORK/repo"
mkdir -p "$REPO/scripts" "$REPO/.cache/tools/bin"
cp "$ROOT/scripts/check-commit-msg.sh" "$ROOT/scripts/check-commits.sh" "$REPO/scripts/"
cp "$ROOT/.commitlint.yaml" "$REPO/"
ln -s "$ROOT/.cache/tools/bin/commitlint" "$REPO/.cache/tools/bin/commitlint"

g() {
  git -C "$REPO" -c user.name="${AUTHOR:-test}" -c user.email=test@example.invalid -c commit.gpgsign=false "$@"
}
commit() { g commit -q --allow-empty -m "$1"; }

g init -q -b main
commit "init"
g tag base
expect pass "区间内没有提交" "$REPO/scripts/check-commits.sh" base..HEAD
commit "$header

$body

$refs"
AUTHOR='dependabot[bot]' commit "$bump

Bumps the golang-x group."
expect pass "合规提交与 Dependabot 提交" "$REPO/scripts/check-commits.sh" base..HEAD
commit "$bump"
expect "1 个提交的提交信息不符合规范" "其他作者的提交必须有正文" "$REPO/scripts/check-commits.sh" base..HEAD
expect "no-such-ref" "区间不存在" "$REPO/scripts/check-commits.sh" no-such-ref..HEAD

echo ">> 通过 $passed 项，失败 $failed 项"
[[ "$failed" -eq 0 ]]
