#!/usr/bin/env bash
# 每个动作仅可触及本次独立压测启动的同名副本。
set -euo pipefail

test "${IOT_TEST_SUITE:-}" = load
project=${IOT_LOAD_PROJECT:?}
[[ "$project" =~ ^starling-load(-[a-z0-9_-]+)?$ && "$project" != "${IOT_DAILY_PROJECT:?}" ]]
[[ "${IOT_PUSH_RUN:?}" =~ ^[0-9]+$ ]]
[[ "${IOT_LOAD_GATEWAY:?}" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]]
cd "${IOT_LOAD_ROOT:?}"
[[ "$(<tmp/load/project)" = "$project" ]]
# shellcheck source=test/load/push/ports.sh
source test/load/push/ports.sh
configure_push_ports
slot=${2:?}
[[ "$slot" =~ ^[0-2]$ ]]
name="$project-push-run-$IOT_PUSH_RUN-$slot"
http_port=$((IOT_LOAD_PUSH_HTTP_PORT + slot))
admin_port=$((IOT_LOAD_PUSH_ADMIN_PORT + slot))
addr="$IOT_LOAD_GATEWAY:$admin_port"
find_instance() {
  docker ps -aq --no-trunc --filter "name=^/$name$" --filter "label=com.docker.compose.project=$project" \
    --filter "label=starling.push.run=$IOT_PUSH_RUN"
}
id="$(find_instance)"
case ${1:?} in
  start)
    # 副本退出后由 Docker 异步删除，同名副本要等删除完成才能启动。
    for ((i = 0; i < 100; i++)); do
      [[ -n "$id" ]] || break
      sleep 0.1
      id="$(find_instance)"
    done
    if [[ -n "$id" ]]; then
      echo "同名副本 $name 仍然存在" >&2
      exit 1
    fi
    unset previous_http previous_admin
    check_push_ports "$http_port" "$admin_port"
    COMPOSE_PROJECT_NAME="$project" docker compose -p "$project" --project-directory deploy/compose \
      -f deploy/compose/docker-compose.yaml -f deploy/compose/docker-compose.load.yaml -f test/load/push/host.yaml \
      --profile infra --profile demo --profile observability run --no-deps --rm --detach --no-tty \
      --name "$name" --label "starling.push.run=$IOT_PUSH_RUN" \
      -e "IOT_PUSH_HTTP__ADDR=127.0.0.1:$http_port" -e "IOT_PUSH_APP__ADMIN__ADDR=$addr" push >/dev/null
    curl --noproxy '*' --retry 60 --retry-connrefused --retry-delay 1 --max-time 2 --silent --fail \
      "http://$addr/readyz" >/dev/null
    state="$(docker inspect --format '{{.State.Running}} {{index .Config.Labels "starling.push.run"}}' "$name")"
    [[ "$state" = "true $IOT_PUSH_RUN" ]]
    ;;
  stop)
    test -z "$id" || docker stop -t 50 "$id" >/dev/null
    ;;
  kill|pause|resume)
    test -n "$id"
    case $1 in
      kill) signal=KILL ;;
      pause) signal=STOP ;;
      resume) signal=CONT ;;
    esac
    docker kill --signal "$signal" "$id" >/dev/null
    ;;
  *) exit 2 ;;
esac
