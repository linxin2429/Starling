#!/usr/bin/env bash
# 在 SIM-6 的独立环境中启动和恢复宿主机网络上的 push 副本。
set -euo pipefail

test "${IOT_TEST_SUITE:-}" = load
project=${IOT_LOAD_PROJECT:?}
[[ "$project" =~ ^starling-load(-[a-z0-9_-]+)?$ && "$project" != "${IOT_DAILY_PROJECT:?}" ]]
cd "${IOT_LOAD_ROOT:?}"
[[ "$(<tmp/load/project)" = "$project" ]]
export IOT_PUSH_RUN=$$ IOT_PUSH_CASE=${1:-baseline}
replicas=1
case "$IOT_PUSH_CASE" in
  baseline|single|control|slow|overload|adapter|connector|device|nats) ;;
  revoke|rolling|kill|pause|blackhole) replicas=2 ;;
  *) echo "未知 push 场景" >&2; exit 2 ;;
esac
# shellcheck source=test/load/push/ports.sh
source test/load/push/ports.sh
configure_push_ports

previous="$(docker ps --no-trunc -q --filter "label=com.docker.compose.project=$project" \
  --filter 'label=com.docker.compose.service=push' --filter 'label=com.docker.compose.oneoff=False')"
[[ "$previous" =~ ^[a-f0-9]{64}$ ]]
[[ "$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' "$previous")" = "$PWD/deploy/compose" ]]
previous_http="$(docker port "$previous" 8080/tcp)"
previous_admin="$(docker port "$previous" 9090/tcp)"
check_push_ports "${push_ports[@]}"
unset previous_http previous_admin
if [[ $(ulimit -n) != unlimited && $(ulimit -n) -lt 65536 ]]; then
  ulimit -n 65536
fi
sd=deploy/observability/prometheus/file_sd/load-push.local.yaml
(
  set -C
  printf '%s\n' "- targets: ['$IOT_LOAD_GATEWAY:$IOT_LOAD_PUSH_ADMIN_PORT', '$IOT_LOAD_GATEWAY:$((IOT_LOAD_PUSH_ADMIN_PORT + 1))', '$IOT_LOAD_GATEWAY:$((IOT_LOAD_PUSH_ADMIN_PORT + 2))']" \
    '  labels: {service: push}' > "$sd"
)
proxy=
cleanup() {
  local failed=0
  trap - EXIT
  for slot in 0 1 2; do
    bash test/load/push/instance.sh resume "$slot" 2>/dev/null || true
    bash test/load/push/instance.sh stop "$slot" || failed=1
  done
  if [[ -n "$proxy" ]]; then docker stop "$proxy" >/dev/null || failed=1; fi
  rm -- "$sd" || failed=1
  docker start "$previous" >/dev/null || failed=1
  if (( failed )); then
    echo "请检查压测项目 $project 中的 push 副本是否恢复" >&2
    exit 1
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
chmod 0644 "$sd"
docker stop -t 50 "$previous" >/dev/null
check_push_ports "${push_ports[@]}"
for ((i=0; i<replicas; i++)); do
  bash test/load/push/instance.sh start "$i"
done
if [[ "$IOT_PUSH_CASE" = blackhole ]]; then
  check_push_ports "$IOT_LOAD_TOXIPROXY_PORT" "$IOT_LOAD_TOXIPROXY_PROXY_PORT"
  proxy="$(docker run --detach --rm --network host --read-only --cap-drop ALL \
    --name "$project-push-proxy-$IOT_PUSH_RUN" --label "starling.push.run=$IOT_PUSH_RUN" \
    ghcr.io/shopify/toxiproxy:2.9.0 -host 127.0.0.1 -port "$IOT_LOAD_TOXIPROXY_PORT")"
  curl --noproxy '*' --retry 20 --retry-connrefused --retry-delay 1 --max-time 2 --silent --fail \
    "http://127.0.0.1:$IOT_LOAD_TOXIPROXY_PORT/version" >/dev/null
  [[ "$(docker inspect --format '{{.State.Running}}' "$proxy")" = true ]]
fi
(cd test && "${GO:-go}" test -tags e2e -count=1 -v -timeout=120m -run '^TestPushLoad$' ./load/push)
