#!/usr/bin/env bash
# 离线配置与规则验证。使用 Compose 同版本的临时容器，不连接其他网络或数据卷。
set -euo pipefail
cd "$(dirname "$0")/.."
case ${1:-} in
  ""|--grafana) ;;
  *) echo "usage: $0 [--grafana]" >&2; exit 2 ;;
esac
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/check-observability.XXXXXX")
grafana=
cleanup() {
  if [[ -n $grafana ]]; then
    docker rm -f "$grafana" >/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT
root="$PWD/deploy/observability"
sandbox=(--rm --network none -e GOMAXPROCS=2)
prom=prom/prometheus:v3.16.0
rules="$root/prometheus/rules"

# 每条告警均应指向本仓库的处置手册，并在手册中能查到该告警。
awk '
  $2=="alert:" {
    if (name) exit 1
    name=$3
  }
  $1=="runbook_url:" {
    if (!name) exit 1
    gsub(/"/,"",$2)
    print name, $2
    name=""
    count++
  }
  END { if (name || !count) exit 1 }
' "$rules"/*.rules.yaml >"$work/links"
while read -r name file; do
  if [[ ! $file =~ ^docs/ops/runbooks/[a-z0-9-]+/[a-z0-9-]+\.md$ || ! -f $file ]] ||
    ! grep -Fq -- "$name" "$file"; then
    echo "告警 $name 的手册未登记或无法读取，路径为 $file" >&2
    exit 1
  fi
done <"$work/links"
echo "已核对 $(wc -l <"$work/links") 条告警的操作手册"

# 数据源和标识必须稳定。仅替换 Grafana 的实例变量，所有 PromQL 都交给实际规则解析器。
jq -es '
  (length == ([.[].uid] | unique | length))
  and all(.[]; .uid | startswith("iot-"))
  and all(.[]; (.panels | length) == ([.panels[].id] | unique | length))
  and all(.[].templating.list[]?; .name | IN("environment","namespace","instance"))
  and all(.[].panels[].targets[]?; .datasource.type != "prometheus" or (.expr | length > 0))
' "$root"/grafana/dashboards/*.json >/dev/null
for file in "$root"/grafana/dashboards/*.json; do
  name=${file##*/}
  jq -e --arg uid "${name%.json}" '.uid == $uid' "$file" >/dev/null
done
jq -s '
  [.[].panels[].targets[]? | select(.datasource.type == "prometheus") | .expr | gsub("\\$instance"; ".*")] as $expressions
  | {groups: [{name: "dashboard-promql", rules:
    ($expressions | to_entries | map({record: ("dashboard_query_" + (.key | tostring)), expr: .value}))}]}
' "$root"/grafana/dashboards/*.json >"$work/queries.yaml"
chmod 644 "$work/queries.yaml"
docker run "${sandbox[@]}" -v "$work/queries.yaml:/queries.yaml:ro" --entrypoint promtool "$prom" check rules /queries.yaml
docker run "${sandbox[@]}" -v "$root/prometheus:/etc/prometheus:ro" --entrypoint promtool "$prom" check config /etc/prometheus/prometheus.yaml
amtool() {
  docker run "${sandbox[@]}" -v "$root/alertmanager:/config:ro" --entrypoint amtool prom/alertmanager:v0.34.2 "$@"
}
amtool check-config /config/alertmanager.yaml
verify_route() {
  amtool config routes test --config.file=/config/alertmanager.yaml --verify.receivers="$1" \
    alertname=IotRouteCheck "team=$2" "severity=$3"
}
verify_route security-oncall security info
verify_route mailpit platform critical
verify_route blackhole platform info
docker run "${sandbox[@]}" -v "$rules:/rules:ro" -w /rules --entrypoint /bin/sh "$prom" -ec 'promtool test rules tests/*.rules.test.yaml'

# 提供真实 provisioning 检查，断言每份看板和数据源均可在临时 Grafana 查询。
if [[ ${1:-} == --grafana ]]; then
  grafana=$(docker run -d "${sandbox[@]}" \
    -e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
    -e GF_ANALYTICS_REPORTING_ENABLED=false -e GF_ANALYTICS_CHECK_FOR_UPDATES=false \
    -e GF_PLUGINS_PREINSTALL_DISABLED=true \
    -v "$root/grafana/provisioning:/etc/grafana/provisioning:ro" \
    -v "$root/grafana/dashboards:/var/lib/grafana/dashboards:ro" grafana/grafana:13.2.5)
  read_grafana() {
    docker exec "$grafana" wget -qO- "http://127.0.0.1:3000/api/$1"
  }
  deadline=$((SECONDS + 90))
  until read_grafana dashboards/uid/iot-p3 > /dev/null 2>&1; do
    if ((SECONDS >= deadline)); then
      echo "Grafana 未加载 P3 看板" >&2
      exit 1
    fi
    sleep 1
  done
  for file in "$root"/grafana/dashboards/*.json; do
    uid=$(jq -r .uid "$file")
    panels=$(jq '.panels | length' "$file")
    read_grafana "dashboards/uid/$uid" | jq -e --arg uid "$uid" --argjson n "$panels" \
      '.dashboard.uid == $uid and (.dashboard.panels | length) == $n' >/dev/null
    echo "Grafana 已加载 $uid ($panels)"
  done
  for uid in prometheus tempo loki; do
    read_grafana "datasources/uid/$uid" | jq -e --arg uid "$uid" '.uid == $uid' >/dev/null
  done
fi
