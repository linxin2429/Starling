#!/usr/bin/env bash
# 只用于 p1-e2e.yml 的一次性运行器。CI 步骤间以本次运行的专属目录记录资源归属。
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077

fail() {
  echo "::error::$1" >&2
  exit 1
}

[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted &&
  ${GITHUB_RUN_ID:-} =~ ^[0-9]+$ && ${GITHUB_RUN_ATTEMPT:-} =~ ^[0-9]+$ ]] ||
  fail "全栈 CI 需要一次性 GitHub 托管运行器，本地复现见 docs/ops/p1-e2e.md"

project="starling-e2e-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
state="$PWD/tmp/$project"
log="$state/stage.log"
dir=deploy/compose
export COMPOSE_PROJECT_NAME="$project" COMPOSE_PARALLEL_LIMIT=3 PUSH=0
export TMPDIR="$state" GOTMPDIR="$state"
compose=(docker compose --project-name "$project" --project-directory "$dir"
  -f "$dir/docker-compose.yaml" --env-file "$dir/.env" --profile '*')

# smoke、verify-obs 与 go test 的失败输出可能带请求、响应或环境变量。仅显示受控的阶段名和状态。
stage() {
  local label=$1 code
  shift
  printf '>> %s（剩余 %s MiB）\n' "$label" "$(df -Pk . | awk 'NR == 2 {print int($4/1024)}')"
  if "$@" >"$log" 2>&1; then
    return 0
  else
    code=$?
  fi
  fail "$label 失败，退出码 $code。按 docs/ops/p1-e2e.md 在隔离环境复现"
}

clean() {
  # 初始化前失败、拒绝使用已有环境或清理步骤重入时均无事可做。
  [[ -d $state ]] || return 0
  if [[ -e $state/started ]]; then
    grep -Fxq "COMPOSE_PROJECT_NAME=$project" "$dir/.env" || fail "项目名已变化，停止回收"
    # 直接使用已生成的配置，避免 make clean-data 重新编译 iotctl，磁盘不足时仍可回收卷。
    stage "回收 $project" "${compose[@]}" down --timeout 15 --volumes --remove-orphans
  fi
  if [[ -d $dir/data/secrets ]]; then rm -r -- "$dir/data/secrets"; fi
  if [[ -d $dir/data ]]; then rmdir "$dir/data"; fi
  if [[ -f $dir/.env ]]; then unlink "$dir/.env"; fi
  rm -r -- "$state"
}

case ${1:-} in
  clean) clean; exit 0 ;;
  run) ;;
  *) fail "用法：ci-e2e.sh run|clean" ;;
esac

for path in "$dir/.env" "$dir/data"; do
  [[ ! -e $path && ! -L $path ]] || fail "检测到已有 $path，拒绝覆盖"
done
mkdir -p tmp
mkdir "$state"
# 固定同一轮构建时间，避免每次 make env 都因 -ldflags 变化重新链接 iotctl。
BUILD_TIME=$(date -u +%Y-%m-%dT%H:%M:%SZ)
export BUILD_TIME
if (( $(df -Pk . | awk 'NR == 2 {print $4}') < 30 * 1024 * 1024 )); then
  echo "::warning::可用磁盘低于全栈建议的 30 GiB，请留意各阶段余量"
fi
# docker-demo 从 .env 读取构建标签，必须与 Compose 项目名一致。
sed "s/^COMPOSE_PROJECT_NAME=.*/COMPOSE_PROJECT_NAME=$project/" "$dir/.env.example" >"$dir/.env"
grep -Fxq "COMPOSE_PROJECT_NAME=$project" "$dir/.env" || fail "模板缺少 COMPOSE_PROJECT_NAME"
stage "准备配置和密钥" make env
stage "预拉取第三方镜像" "${compose[@]}" pull --quiet --ignore-buildable
touch "$state/started"
stage "构建并冷启动" make up UP_TIMEOUT=600
stage "核验分区维护" make partitions
# 分两次调用，make seed seed 在同一进程中只会执行一次。
stage "首次写入种子" make seed
stage "重复写入种子" make seed
stage "全栈冒烟" make smoke
stage "观测关联" make verify-obs
flags="-json -p 1 -timeout 30m"
stage "枚举验收用例" make e2e E2E_FLAGS="$flags -list ^Test"
mv "$log" "$state/list.json"
stage "业务与安全验收" make e2e E2E_FLAGS="$flags"
# requireEnv 在配置不全时会跳过用例，go test 仍可返回 0。
./scripts/check-e2e-results.sh "$state/list.json" "$log"
echo "✓ 全栈验收通过"
