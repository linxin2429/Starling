#!/usr/bin/env bash
# SIM-6 的本机入口。命令在仓库根目录执行，容器操作始终指定项目。
set -euo pipefail
umask 077

load_root=$(pwd -P)
script_dir=$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
if [[ "$load_root" == / || "$script_dir" != "$load_root/test/load/pipeline" || -L "${BASH_SOURCE[0]}" ]]; then
  echo "请在当前脚本所属工作树的仓库根目录运行压测命令。" >&2
  exit 2
fi
readonly load_root
readonly compose_dir="$load_root/deploy/compose"
readonly work="$load_root/tmp/load"

# 锁、凭据、清理目标均须留在本工作树内。外部命令返回后删除前再次检查。
check_work_paths() {
  local path
  for path in "$load_root/tmp" "$load_root/tmp/load.lock" "$work" "$work/project" \
    "$work/nats.env" "$work/nats.env.new" "$work/smoke.json"; do
    if [[ -L "$path" ]]; then
      echo "压测目录、锁和凭据文件不允许使用符号链接。" >&2
      exit 2
    fi
  done
}

check_work_paths
# shellcheck source=/dev/null
set -a
# shellcheck disable=SC1091
source "$compose_dir/.env"
set +a
mkdir -p "$load_root/tmp"
exec 9>>"$load_root/tmp/load.lock"
if ! flock -n 9; then
  echo "已有压测命令运行中，拒绝并发改变压测环境。" >&2
  exit 2
fi
daily=${COMPOSE_PROJECT_NAME:-starling}
project=${IOT_LOAD_PROJECT:-starling-load}
if [[ ! "$project" =~ ^starling-load(-[a-z0-9_-]+)?$ || "$project" == "$daily" ]]; then
  echo "IOT_LOAD_PROJECT 必须为 starling-load 或其带后缀的项目名，且必须与日常项目不同。" >&2
  exit 2
fi

check_local_docker() {
  local endpoint=${DOCKER_HOST:-}
  if [[ -z "$endpoint" || -n "${DOCKER_CONTEXT:-}" ]]; then
    endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
  fi
  if [[ "$endpoint" != unix:///* ]]; then
    echo "压测只支持本机 Docker Unix socket。" >&2
    exit 2
  fi
}

# 复用已有压测项目前检查本工作树的标记和 Compose 项目标签，拒绝接管其他工作树的容器或卷。
check_owner() {
  local dirs dir volumes
  check_work_paths
  if [[ -e "$work/project" && "$(<"$work/project")" != "$project" ]]; then
    echo "$work 属于另一个压测项目，请先使用原项目名清理。" >&2
    exit 2
  fi
  dirs=$(docker ps -a --filter "label=com.docker.compose.project=$project" \
    --format '{{.Label "com.docker.compose.project.working_dir"}}')
  volumes=$(docker volume ls -q --filter "label=com.docker.compose.project=$project")
  if [[ ! -e "$work/project" && -n "$dirs$volumes" ]]; then
    echo "$project 已存在且与本工作树没有关联，请另选 IOT_LOAD_PROJECT。" >&2
    exit 2
  fi
  while IFS= read -r dir; do
    if [[ -n "$dir" && "$dir" != "$compose_dir" ]]; then
      echo "$project 正在其他工作树使用，请另选 IOT_LOAD_PROJECT。" >&2
      exit 2
    fi
  done <<<"$dirs"
}

check_local_docker
check_owner

has_running() {
  local containers
  containers=$(docker ps -q --filter "label=com.docker.compose.project=$1") || exit 1
  [[ -n "$containers" ]]
}

check_daily_stopped() {
  if has_running "$daily"; then
    echo "日常项目 $daily 仍在运行，端口与压测项目共用。请先执行 make down。" >&2
    exit 2
  fi
}

# 核对全部四个运行中的节点，避免滚动变更中只有部分节点启用了试验参数。
check_connector_profile() {
  local nodes service marker mode="" seen=" " count=0
  nodes=$(docker ps --filter "label=com.docker.compose.project=$project" \
    --format '{{.Label "com.docker.compose.service"}}|{{.Label "starling.load.connector-density"}}')
  while IFS='|' read -r service marker; do
    [[ "$service" == connector-load-[1-4] ]] || continue
    marker=${marker:-0}
    if [[ "$seen" == *" $service "* || ! "$marker" =~ ^[01]$ || ( -n "$mode" && "$mode" != "$marker" ) ]]; then
      echo "压测环境中接入节点重复或配置不一致。" >&2
      exit 2
    fi
    mode=$marker
    seen+="$service "
    count=$((count+1))
  done <<<"$nodes"
  if [[ "$count" != 4 || "$mode" != "$1" ]]; then
    echo "压测环境与场景不匹配，请核对四个接入节点和启动时的 IOT_LOAD_CONNECTOR_DENSITY。" >&2
    exit 2
  fi
  export IOT_LOAD_ACTIVE_DENSITY=$mode
}

host_gateway() {
  local gateway=${IOT_LOAD_GATEWAY:-}
  if [[ -z "$gateway" ]]; then
    gateway=$(docker network inspect bridge --format '{{(index .IPAM.Config 0).Gateway}}')
  fi
  if [[ ! "$gateway" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ||
        ! "$gateway" =~ ^(10|127|172\.(1[6-9]|2[0-9]|3[01])|192\.168)\. ]]; then
    echo "IOT_LOAD_GATEWAY 必须是本机私网或回环 IPv4 地址。" >&2
    exit 2
  fi
  local -a octets
  local part
  IFS=. read -ra octets <<<"$gateway"
  for part in "${octets[@]}"; do
    if [[ "$part" =~ ^0[0-9] ]] || (( 10#$part > 255 )); then
      echo "IOT_LOAD_GATEWAY 包含无效的 IPv4 数字段。" >&2
      exit 2
    fi
  done
  export IOT_LOAD_GATEWAY=$gateway
}

prepare_work() {
  mkdir -p "$work"
  chmod 0700 "$work"
  if [[ ! -e "$work/project" ]]; then
    printf '%s\n' "$project" >"$work/project"
  fi
}

prepare_cluster() {
  prepare_work
  if [[ ! -s "$work/nats.env" ]]; then
    local password
    password=$(openssl rand -hex 32)
    {
      printf 'IOT_NATS_CLUSTER_PASSWORD=%s\n' "$password"
      printf 'IOT_NATS_ROUTE_1=nats-route://load-route:%s@nats:6222\n' "$password"
      printf 'IOT_NATS_ROUTE_2=nats-route://load-route:%s@nats-2:6222\n' "$password"
      printf 'IOT_NATS_ROUTE_3=nats-route://load-route:%s@nats-3:6222\n' "$password"
    } >"$work/nats.env.new"
    mv "$work/nats.env.new" "$work/nats.env"
  fi
}

compose() {
  local -a overlays=()
  if [[ ${IOT_LOAD_CONNECTOR_DENSITY:-0} == 1 ]]; then
    overlays+=(-f "$compose_dir/docker-compose.density.yaml")
  fi
  COMPOSE_PROJECT_NAME="$project" docker compose -p "$project" --project-directory "$compose_dir" \
    -f "$compose_dir/docker-compose.yaml" -f "$compose_dir/docker-compose.load.yaml" \
    "${overlays[@]}" \
    --profile infra --profile observability --profile demo "$@"
}

# 保留卷重启时，三个节点的 /healthz 可在已有流选主前通过。此时发出的 STREAM.INFO
# 请求会一直等到超时。仅轮询只读监控端点，空卷不要求预先存在业务流。
streams_ready() {
  compose exec -T nats wget -q -T 3 -O - 'http://127.0.0.1:8222/jsz?streams=true' |
    jq -e '
      def leader: type == "string" and length > 0;
      [.account_details[]?.stream_detail[]?] as $streams
      | .meta_cluster.cluster_size == 3
        and (.meta_cluster.leader | leader)
        and .streams == ($streams | length)
        and all($streams[]; .cluster.leader | leader)
    ' >/dev/null
}

start_environment() {
  check_daily_stopped
  host_gateway
  local timeout=${IOT_LOAD_TIMEOUT:-300}
  if [[ ! "$timeout" =~ ^[1-9][0-9]*$ ]]; then
    echo "UP_TIMEOUT 必须是正整数秒。" >&2
    exit 2
  fi
  if ! command -v jq >/dev/null; then
    echo "检查 JetStream 流选主需要 jq，请先安装。" >&2
    exit 2
  fi
  prepare_cluster
  local service names
  local -a services=() init_services=()
  compose config --no-env-resolution --format json | "$compose_dir/check-ports.sh"
  names=$(compose config --services)
  while read -r service; do
    if [[ " $IOT_LOAD_INIT_SERVICES " == *" $service "* ]]; then
      init_services+=("$service")
    else
      services+=("$service")
    fi
  done <<<"$names"
  compose up -d --wait --wait-timeout "$timeout" nats nats-2 nats-3
  local deadline=$((SECONDS + timeout))
  until streams_ready; do
    if (( SECONDS >= deadline )); then
      echo "JetStream 元数据或已有流在 ${timeout}s 内未完成选主，未启动初始化任务。" >&2
      exit 1
    fi
    sleep 1
  done
  compose up -d --wait --wait-timeout "$timeout" "${services[@]}"
  for service in "${init_services[@]}"; do
    compose run --rm --no-TTY "$service"
  done
  # 仅这里的 pg_monitor 需要读取 iot_device 的 pg_stat_statements（D-N-16）。
  compose exec -T postgres sh -ec \
    'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d iot_device -c "GRANT USAGE ON SCHEMA public TO iot_monitor"'
}

run_suite() (
  export IOT_TEST_SUITE=load IOT_LOAD_PROJECT="$project" IOT_DAILY_PROJECT="$daily"
  export IOT_LOAD_ACTION="$1" IOT_LOAD_ROOT="$load_root"
  cd "$load_root/test"
  "${GO:-go}" test -count=1 -tags e2e -timeout 6h -v -run '^TestLoadPipeline$' ./load/pipeline
)

case "${1:-}" in
  check) check_daily_stopped ;;
  up) start_environment ;;
  down)
    host_gateway
    prepare_cluster
    compose down --remove-orphans
    ;;
  exec)
    host_gateway
    check_daily_stopped
    if ! has_running "$project"; then
      echo "请先执行 make load-up。" >&2
      exit 2
    fi
    check_connector_profile "${IOT_LOAD_CONNECTOR_DENSITY:-0}"
    prepare_work
    shift
    export IOT_TEST_SUITE=load IOT_LOAD_PROJECT="$project" IOT_DAILY_PROJECT="$daily" IOT_LOAD_ROOT="$load_root"
    mkdir -p bin
    CGO_ENABLED=0 "${GO:-go}" build -trimpath -o bin/simulator ./apps/simulator/cmd/simulator
    "$@"
    ;;
  run)
    host_gateway
    if [[ "${SCENARIO:-smoke}" == smoke ]]; then
      if ! has_running "$daily"; then
        echo "smoke 使用日常环境，请先执行 make up 和 make seed。" >&2
        exit 2
      fi
    else
      check_daily_stopped
      if ! has_running "$project"; then
        echo "请先执行 make load-up。" >&2
        exit 2
      fi
      if [[ "$SCENARIO" == p2-connector-density ]]; then
        check_connector_profile 1
      else
        check_connector_profile 0
      fi
    fi
    prepare_work
    run_suite run
    ;;
  clean)
    host_gateway
    prepare_cluster
    compose down --volumes --remove-orphans
    if [[ -s "$work/smoke.json" ]]; then
      if ! has_running "$daily"; then
        echo "压测卷已清理。请在 make up 后再执行 make load-clean，撤销日常环境 smoke 应用密钥。" >&2
        exit 2
      fi
      run_suite revoke
    fi
    check_work_paths
    if [[ ! -f "$work/project" || "$(<"$work/project")" != "$project" ]]; then
      echo "压测项目标记已变更，拒绝清理。" >&2
      exit 2
    fi
    rm -rf -- "$work"
    ;;
  *)
    echo "用法：environment.sh check|up|run|down|clean|exec <命令> ..." >&2
    exit 2
    ;;
esac
