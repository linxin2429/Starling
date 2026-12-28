#!/usr/bin/env bash
# 在独立内网中验证业务告警的产生、分组通知与解除。所有邮件仅进入临时 Mailpit。
set -euo pipefail
cd "$(dirname "$0")/.."
for bin in docker jq; do
  command -v "$bin" >/dev/null || { echo "缺少 $bin" >&2; exit 1; }
done
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/check-alerts.XXXXXX")
network=
containers=()
cleanup() {
  local code=$?
  if (( ${#containers[@]} )); then
    docker rm -fv "${containers[@]}" >/dev/null || code=1
  fi
  if [[ -n $network ]]; then
    docker network rm "$network" >/dev/null || code=1
  fi
  rm -r "$work"
  exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

root="$PWD/deploy/observability"
# 不发布宿主端口，不加入现有网络，不挂载本地环境凭据或持久卷。
network=$(docker network create --internal "${work##*/}")
start_component() {
  local service=$1 id
  shift
  id=$(docker run -d --network "$network" --network-alias "$service" -e GOMAXPROCS=2 "$@")
  containers+=("$id")
}
get() {
  docker exec "$source_id" wget -q -T 4 -O - "http://$1"
}
await_check() {
  local until_time=$((SECONDS + 125))
  until "$@" 2>/dev/null; do
    if ((SECONDS >= until_time)); then
      echo "超时，未取得告警状态 $*" >&2
      exit 1
    fi
    sleep 2
  done
}
set_partition_count() {
  printf '# TYPE iot_alarm_future_partitions gauge\niot_alarm_future_partitions %d\n' "$1" >"$work/samples/next"
  mv "$work/samples/next" "$work/samples/metrics.txt"
}
sampled() {
  get 'prometheus:9090/api/v1/query?query=iot_alarm_future_partitions' |
    jq -e --arg value "$1" '.status=="success" and (.data.result|length)==1 and .data.result[0].value[1]==$value' >/dev/null
}
received() {
  get 'alertmanager:9093/api/v2/alerts' | jq -e '
    any(.[]; .labels.alertname=="IotAlarmPartitionMissing" and .labels.service=="alarm"
      and .labels.severity=="warning" and .status.state=="active"
      and .annotations.runbook_url=="docs/ops/runbooks/alarm/iot-alarm-partition-missing.md"
      and .receivers[0].name=="mailpit")
  ' >/dev/null
}
cleared() {
  get 'alertmanager:9093/api/v2/alerts' |
    jq -e 'all(.[]; .labels.alertname!="IotAlarmPartitionMissing")' >/dev/null
}
delivered() {
  get 'mailpit:8025/api/v1/messages' | jq -e --arg phase "$1" '
    [.messages[] | select((.Subject | contains("IotAlarmPartitionMissing"))
      and (.Subject | startswith("["+$phase)) and .To[0].Address=="oncall@iot.local")] | length==1
  ' >/dev/null
}

mkdir "$work/samples"
set_partition_count 2
cat >"$work/prometheus.yaml" <<'YAML'
global:
  scrape_interval: 2s
  scrape_timeout: 1s
  evaluation_interval: 15s
  external_labels:
    env: isolated
    cluster: alert-test
rule_files:
  - /config/alarm.rules.yaml
alerting:
  alertmanagers:
    - static_configs:
        - targets: ["alertmanager:9093"]
scrape_configs:
  - job_name: alarm
    metrics_path: /metrics.txt
    static_configs:
      - targets: ["samples:8080"]
YAML
chmod 644 "$work/prometheus.yaml"
start_component samples -v "$work/samples:/samples:ro" busybox:1.38.0-musl httpd -f -p 8080 -h /samples
source_id=${containers[0]}
start_component mailpit axllent/mailpit:v1.33.1
start_component alertmanager -v "$root/alertmanager:/config:ro" prom/alertmanager:v0.34.2 \
  --config.file=/config/alertmanager.yaml --cluster.listen-address=
start_component prometheus -v "$work/prometheus.yaml:/config/prometheus.yaml:ro" \
  -v "$root/prometheus/rules/alarm.rules.yaml:/config/alarm.rules.yaml:ro" \
  prom/prometheus:v3.16.0 --config.file=/config/prometheus.yaml

await_check sampled 2
await_check cleared
set_partition_count 1
await_check sampled 1
await_check received
await_check delivered FIRING
echo '分区告警已触发，Alertmanager 的路由、手册和 Mailpit 收件人均符合预期'
set_partition_count 2
await_check sampled 2
await_check cleared
await_check delivered RESOLVED
await_check delivered FIRING
echo '分区已恢复，告警已解除，临时邮箱中各有一次触发和解除通知'
