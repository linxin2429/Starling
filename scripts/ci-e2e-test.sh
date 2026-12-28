#!/usr/bin/env bash
# 只调用临时目录中的 make、go 和 docker 替身，不需要也不会连接 Docker。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/ci-e2e-test.XXXXXX")
trap 'rm -r -- "$work"' EXIT
mkdir -p "$work"/{bin,scripts,deploy/compose,test/e2e}
cp scripts/{ci-e2e,check-e2e-results}.sh "$work/scripts/"
cp test/e2e/run.sh "$work/test/e2e/"
cd "$work"
export PATH="$work/bin:$PATH" GITHUB_ACTIONS=true RUNNER_ENVIRONMENT=github-hosted
export GITHUB_RUN_ID=123 GITHUB_RUN_ATTEMPT=2 PUSH=1 COMPOSE_PROJECT_NAME=starling
echo "COMPOSE_PROJECT_NAME=starling" >deploy/compose/.env.example

# 一组用例在两个包中同名。另一用例的子用例通过不能替代其顶层 pass。
pkg=github.com/linxin2429/Starling/test/e2e
for pair in "$pkg TestA" "$pkg TestB" "$pkg/security TestA"; do
  read -r name test <<<"$pair"
  printf '{"Package":"%s","Action":"output","Output":"%s\\n"}\n' "$name" "$test" >>list
  printf '{"Package":"%s","Action":"pass","Test":"%s"}\n' "$name" "$test" >>passed
done
printf '{"Package":"%s","Action":"pass","Test":"TestB/nested"}\n' "$pkg" >>passed
printf '{"Package":"%s","Action":"pass"}\n' "$pkg" "$pkg/security" | tee -a list >>passed

cat >bin/make <<'SH'
#!/usr/bin/env bash
set -euo pipefail
echo "private-output" >&2
echo "private-output"
[[ $PUSH == 0 && $COMPOSE_PROJECT_NAME == starling-e2e-123-2 ]]
grep -Fxq "COMPOSE_PROJECT_NAME=$COMPOSE_PROJECT_NAME" deploy/compose/.env
echo "$1" >>calls
case $1 in
  env) mkdir -p deploy/compose/data/secrets; echo private-output >deploy/compose/data/secrets/local ;;
  up) [[ $2 == UP_TIMEOUT=600 && ${FAIL:-} != up ]] ;;
  seed) if [[ ${FAIL:-} == seed && $(grep -cx seed calls) == 2 ]]; then exit 1; fi ;;
  e2e)
    case $2 in
      'E2E_FLAGS=-json -p 1 -timeout 30m -list ^Test') cat list ;;
      'E2E_FLAGS=-json -p 1 -timeout 30m') cat "${RESULTS:-passed}" ;;
      *) exit 2 ;;
    esac ;;
esac
SH
cat >bin/docker <<'SH'
#!/usr/bin/env bash
set -euo pipefail
echo "private-output" >&2
[[ $1 == compose && $2 == --project-name && $3 == starling-e2e-123-2 ]]
case "$*" in
  *'--profile * pull --quiet --ignore-buildable') echo pull >>calls; [[ ${FAIL:-} != pull ]] ;;
  *'--profile * down --timeout 15 --volumes --remove-orphans') echo down >>calls; [[ ${FAIL:-} != down ]] ;;
  *) exit 2 ;;
esac
SH
chmod +x bin/{make,docker}

expect() {
  local want=$1 label=$2 got
  shift 2
  if "$@" >out 2>&1; then got=pass; else got=fail; fi
  if [[ $got != "$want" ]] || grep -Fq private-output out; then
    echo "✗ $label（期望 $want，实际 $got，检查日志泄露）" >&2
    exit 1
  fi
  echo "  ✓ $label"
}

echo ">> ci-e2e.sh 自测"
run=./scripts/ci-e2e.sh
expect fail "拒绝共用运行器" env RUNNER_ENVIRONMENT=self-hosted "$run" run
echo "keep" >deploy/compose/.env
expect fail "拒绝使用已有环境" "$run" run
expect pass "拒绝后清理无副作用" "$run" clean
[[ ! -e calls && $(cat deploy/compose/.env) == keep ]]
unlink deploy/compose/.env

expect pass "冷启动和全量验收，命令输出不外泄" "$run" run
[[ $(paste -sd, calls) == env,pull,up,partitions,seed,seed,smoke,verify-obs,e2e,e2e ]]
expect pass "不同尝试不能回收已有项目" env GITHUB_RUN_ATTEMPT=3 "$run" clean
[[ -e deploy/compose/.env && $(tail -1 calls) == e2e ]]
expect fail "回收失败不能被掩盖" env FAIL=down "$run" clean
expect pass "回收项目卷、凭据和临时日志" "$run" clean
[[ ! -e deploy/compose/.env && ! -e deploy/compose/data && ! -e tmp/starling-e2e-123-2 ]]

for failed in pull up seed; do
  : >calls
  expect fail "$failed 失败中止" env FAIL="$failed" "$run" run
  [[ $(tail -1 calls) == "$failed" ]]
  expect pass "$failed 失败后清理" "$run" clean
  if [[ $failed == pull ]]; then [[ $(tail -1 calls) == pull ]]; else [[ $(tail -1 calls) == down ]]; fi
done

sed 's/"pass","Test":"TestB\/nested"/"skip","Test":"TestB\/nested"/' passed >skipped
expect fail "命令返回成功但子用例跳过" env RESULTS=skipped "$run" run
expect pass "校验失败后清理" "$run" clean
check=./scripts/check-e2e-results.sh
grep -v '"Test":"TestB"' passed >missing
expect fail "缺少顶层用例" "$check" list missing
grep -v '/security' passed >missing
expect fail "缺少安全包" "$check" list missing
grep -v '"pass"}' passed >missing
expect fail "缺少包级通过标记" "$check" list missing
expect fail "清单与结果均为空" "$check" /dev/null /dev/null
sed '1p' list >duplicate-list
sed '1p' passed >duplicate-result
expect fail "同一包的重复用例不能在清单和结果中同时多算" "$check" duplicate-list duplicate-result

# 默认分段须保证真实死信注入最后且只执行一次。不能全局忽略重复的包通过事件。
poison=TestDataDLQOverGateway
cp list split-list
printf '{"Package":"%s","Action":"output","Output":"%s\\n"}\n' "$pkg" "$poison" >>split-list
printf '{"Package":"%s","Action":"pass","Test":"%s"}\n' "$pkg" "$poison" >injected
printf '{"Package":"%s","Action":"pass"}\n' "$pkg" >>injected
cat passed injected >split-run
expect pass "正常验收通过后再投递死信" "$check" split-list split-run
cat injected passed >reversed
expect fail "死信注入顺序错误" "$check" split-list reversed
expect fail "缺少死信注入" "$check" split-list passed
cat split-run injected >repeated
expect fail "重复死信注入" "$check" split-list repeated
head -n -1 split-run >unfinished
expect fail "注入后主包未通过" "$check" split-list unfinished

cat >bin/go <<'SH'
#!/usr/bin/env bash
set -euo pipefail
echo "$*" >>go-calls
if [[ ${FAIL:-} == yes && "$*" == *" -skip "* ]]; then exit 1; fi
SH
chmod +x bin/go
runner=./test/e2e/run.sh
export GO="$work/bin/go"
expect pass "普通执行分两次，过滤范围精确一致" "$runner" -race -json
printf 'test -race -json -skip ^%s$ ./e2e/...\ntest -race -json -run ^%s$ ./e2e\n' "$poison" "$poison" >wanted
cmp wanted test/go-calls
: >test/go-calls
expect fail "第一段失败即停止，不能继续注入" env FAIL=yes "$runner" -race -json
[[ $(wc -l <test/go-calls) == 1 ]]
for flag in '-run=^TestA$' '--list=^Test' '-skip=^TestA$' '-list' '-run' '-skip'; do
  : >test/go-calls
  expect pass "保留显式选集 $flag" "$runner" "$flag"
  [[ $(cat test/go-calls) == "test $flag ./e2e/..." ]]
done
