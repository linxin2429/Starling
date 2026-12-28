#!/usr/bin/env bash
# 默认只读取受控业务证据。--capture 只在本地 Compose 执行冷柜功能用例，并临时启用处理器诊断日志。
set -euo pipefail
cd "$(dirname "$0")/.."
fail() { echo "$*" >&2; exit 1; }
[[ $# == 0 || ($# == 1 && $1 == --capture) ]] || fail "usage: $0 [--capture]"
for bin in curl jq; do
  command -v "$bin" >/dev/null || fail "缺少命令 $bin"
done
ENV_FILE=${ENV_FILE:-deploy/compose/.env}
VERIFY_TIMEOUT=${VERIFY_TIMEOUT:-180}
[[ $VERIFY_TIMEOUT =~ ^(0|[1-9][0-9]*)$ ]] || fail "VERIFY_TIMEOUT 需为非负整数"
[[ -f $ENV_FILE ]] || fail "需要已启动的日常环境和对应 ENV_FILE"
umask 077
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/verify-p3-obs.XXXXXX")
previous=
restore() {
  if [[ -n $previous ]]; then
    set_level "$previous" || return 1
    previous=
  fi
}
cleanup() {
  local rc=$?
  if ! restore; then
    echo "未能恢复 processor 日志级别，请核对管理端口的 /loglevel" >&2
    rc=1
  fi
  rm -rf "$work"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# 只读取所需字段，不执行环境文件，也不向子进程导出其他服务凭据。
while IFS='=' read -r key val; do
  case $key in
    IOT_GRAFANA_PORT|IOT_PROCESSOR_ADMIN_PORT|IOT_GRAFANA_ADMIN_USER|IOT_GRAFANA_ADMIN_PASSWORD)
      printf -v "$key" '%s' "$val" ;;
  esac
done <"$ENV_FILE"
[[ ${IOT_GRAFANA_PORT:-} =~ ^[0-9]{1,5}$ && -n ${IOT_GRAFANA_ADMIN_USER:-} && -n ${IOT_GRAFANA_ADMIN_PASSWORD:-} ]] || fail "缺少 Grafana 连接参数"
[[ $IOT_GRAFANA_ADMIN_USER != *[[:space:]]* && $IOT_GRAFANA_ADMIN_PASSWORD != *[[:space:]]* ]] || fail "Grafana 本地凭据含非法空白"
printf 'machine 127.0.0.1 login %s password %s\n' "$IOT_GRAFANA_ADMIN_USER" "$IOT_GRAFANA_ADMIN_PASSWORD" >"$work/access"
gf() {
  local endpoint=$1
  shift
  curl -fs --max-time 15 --noproxy '*' --netrc-file "$work/access" "$@" "http://127.0.0.1:$IOT_GRAFANA_PORT/api/$endpoint"
}
set_level() {
  curl -fs --max-time 10 --noproxy '*' -X PUT -H 'Content-Type: application/json' \
    -d "{\"level\":\"$1\"}" "http://127.0.0.1:$IOT_PROCESSOR_ADMIN_PORT/loglevel" |
    jq -e --arg level "$1" '(.level|ascii_downcase) == $level' >/dev/null
}
canonical_mid() {
  local value=${1,,}
  [[ $value =~ ^([0-9a-f]{32}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$ ]] || return 1
  value=${value//-/}
  [[ $value != 00000000000000000000000000000000 ]] || return 1
  echo "${value:0:8}-${value:8:4}-${value:12:4}-${value:16:4}-${value:20:12}"
}
capture() {
  [[ ${IOT_PROCESSOR_ADMIN_PORT:-} =~ ^[0-9]{1,5}$ ]] || fail "缺少 processor 本地管理端口"
  # make e2e 的 env 前置目标会刷新同目录下的本地密钥文件。隔离项目必须同时传入
  # COMPOSE_DIR 与 COMPOSE_ENV，防止把测试项目凭据写入开发者的日常目录。
  local level compose_dir config
  compose_dir=$(cd -P -- "$(dirname -- "$ENV_FILE")" && pwd -P) || fail "找不到 Compose 项目"
  [[ $compose_dir == "$(pwd -P)"/* ]] || fail "采集模式要求项目位于仓库内"
  compose_dir=${compose_dir#"$(pwd -P)"/}
  config="$compose_dir/${ENV_FILE##*/}"
  [[ $config =~ ^[a-zA-Z0-9_.-][a-zA-Z0-9_./-]*$ ]] || fail "Compose 路径包含特殊字符"
  level=$(curl -fs --max-time 10 --noproxy '*' "http://127.0.0.1:$IOT_PROCESSOR_ADMIN_PORT/loglevel" |
    jq -er '.level | ascii_downcase') || fail "无法读取日志级别"
  [[ $level =~ ^(debug|info|warn|error)$ ]] || fail "无法确认原日志级别"
  if [[ $level != debug ]]; then
    previous=$level
    set_level debug || fail "无法开启临时诊断日志"
  fi
  echo '运行 TestP3ColdChain，只取已由业务接口核对的消息标识'
  # 不将请求、收件、账号或原始测试输出落盘。管道中任意步骤失败都不能采信局部结果。
  if ! make e2e COMPOSE_DIR="$compose_dir" COMPOSE_ENV="$config" E2E_FLAGS='-v -run ^TestP3ColdChain$$' 2>&1 |
    awk 'match($0,/P3_(SUCCESS|FAILURE)_MID=[a-fA-F0-9-]+/) {print substr($0,RSTART,RLENGTH)}' >"$work/messages"; then
    fail "冷柜业务用例未通过，请先单独检查 TestP3ColdChain"
  fi
  restore || fail "恢复诊断日志级别失败"
  P3_FAILURE_MID=$(awk -F= '$1=="P3_FAILURE_MID"{v=$2} END{print v}' "$work/messages")
  # Prometheus 每轮只能采集同一结果最近一个 exemplar，可从该用例已核实的任一成功上报取证。
  awk -F= '$1=="P3_SUCCESS_MID"{print $2}' "$work/messages" >"$work/accepted"
  [[ -s $work/accepted ]] || fail "实际业务用例未返回成功上报标识"
}

if [[ ${1:-} == --capture ]]; then
  capture
else
  printf '%s\n' "${P3_SUCCESS_MID:-}" >"$work/accepted"
fi
failure=$(canonical_mid "${P3_FAILURE_MID:-}") || fail "缺少有效 P3_FAILURE_MID"
while read -r mid; do
  success=$(canonical_mid "$mid") || fail "缺少有效 P3_SUCCESS_MID"
  [[ $success != "$failure" ]] || fail "两条路径必须使用不同消息"
  echo "$success"
done <"$work/accepted" >"$work/success"
for trace in "${P3_FAILURE_TRACE_ID:-}" "${P3_SUCCESS_TRACE_ID:-}"; do
  [[ -z $trace || $trace =~ ^[0-9a-f]{32}$ ]] || fail "追踪标识只接受 32 位小写十六进制"
done

# 验证关联配置后才查数据。校验每一条 trace 的原消息、结果、真实 MQTT 来源及同一业务 span。
gf dashboards/uid/iot-processor | jq -e '
  any(.dashboard.panels[].targets[]?; .exemplar == true and (.expr | contains("iot_processor_messages_total")))
' >/dev/null || fail "processor 看板缺少业务 exemplar"
gf datasources/uid/prometheus | jq -e '
  any(.jsonData.exemplarTraceIdDestinations[]?; .name=="trace_id" and .datasourceUid=="tempo")
' >/dev/null || fail "Prometheus 未关联 Tempo"
gf datasources/uid/loki | jq -e '
  any(.jsonData.derivedFields[]?; .matcherType=="label" and .matcherRegex=="trace_id" and .datasourceUid=="tempo")
' >/dev/null || fail "Loki 未关联 Tempo"
template=$(gf datasources/uid/tempo | jq -er '
  .jsonData.tracesToLogsV2 | select(.datasourceUid=="loki") | .query
') || fail "Tempo 未关联 Loki"
[[ $template == *'${__span.tags["service.name"]}'* && $template == *'${__trace.traceId}'* ]] || fail "追踪日志模板缺少服务或链路过滤"

# 每次只取与业务结果对应的 exemplar，不输出 Grafana 原始响应。
exemplars() {
  local result=$1
  gf datasources/proxy/uid/prometheus/api/v1/query_exemplars --get \
    --data-urlencode "query=iot_processor_messages_total{service=\"processor\",result=\"$result\"}" \
    --data-urlencode "start=$start" --data-urlencode "end=$now" |
    jq -er --arg result "$result" '
      .data[]? | select(.seriesLabels.service=="processor" and .seriesLabels.result==$result)
      | .exemplars[]?.labels.trace_id | select(type=="string" and test("^[0-9a-f]{32}$"))
    ' | sort -u
}
logs() {
  gf datasources/proxy/uid/loki/loki/api/v1/query_range --get \
    --data-urlencode "query=$1" --data-urlencode "start=${start}000000000" --data-urlencode "end=${now}000000000" \
    --data-urlencode 'limit=100' |
    jq -er --arg result "$2" '
      .data.result[]? as $row | $row.values[]?
      | select(.[1]=="上行信封处理结果")
      | ($row.stream + (.[2] // {}))
      | select(.service_name=="processor" and .result==$result)
      | select((.trace_id // "") | test("^[a-f0-9]{32}$"))
      | [.mid,.trace_id] | @tsv'
}
trace_matches() {
  local id=$1 mid=$2 result=$3
  gf "datasources/proxy/uid/tempo/api/v2/traces/$id" |
    jq -e --arg mid "$mid" --arg result "$result" '
      def resource($service):
        .. | objects | select(any(.resource.attributes[]?; .key=="service.name" and .value.stringValue==$service));
      def span($name): .. | objects | select(.name==$name and has("spanId"));
      def attr($key;$v): any(.attributes[]?; .key==$key and .value.stringValue==$v);
      any(resource("connector") | span("mqtt.publish"); true)
      and any(resource("processor") | span("processor.UplinkResult"); attr("iot.mid";$mid) and attr("iot.result";$result))
    ' >/dev/null
}
verify() {
  local result=$1 candidates=$2 requested=$3 mid tid query
  local filter='{service_name="processor"} | result="'$result'"'
  now=$(date +%s)
  start=$((now-1800))
  exemplars "$result" >"$work/exemplars" || return 1
  ((furthest >= 1)) || furthest=1
  # 限定本次已核实的一组 MID，避免高流量时只读到最近的其他业务日志。
  filter+=' | mid=~"'"$(paste -sd'|' "$candidates")"'"'
  logs "$filter" "$result" >"$work/logs" || return 1
  ((furthest >= 2)) || furthest=2
  while IFS=$'\t' read -r mid tid; do
    [[ -z $requested || $tid == "$requested" ]] || continue
    grep -Fxq -- "$mid" "$candidates" || continue
    grep -Fxq -- "$tid" "$work/exemplars" || continue
    ((furthest >= 3)) || furthest=3
    trace_matches "$tid" "$mid" "$result" || continue
    furthest=4
    query=${template//'${__span.tags["service.name"]}'/processor}
    query=${query//'${__trace.traceId}'/$tid}
    logs "$query" "$result" >"$work/linked" || continue
    grep -Fxq -- "$mid"$'\t'"$tid" "$work/linked" || continue
    echo "$tid" >"$work/id-$result"
    return 0
  done <"$work/logs"
  return 1
}
echo "$failure" >"$work/failure"
deadline=$((SECONDS + VERIFY_TIMEOUT))
# 仅披露核对进度，不能把原始响应、接入信息或业务标识写到标准错误。
pending=(
  'Prometheus 未返回该处理结果的 exemplar，请核对抓取和原始追踪采样'
  'Loki 未返回对应的处理日志，请核对采集时的 DEBUG 级别和日志接收'
  '处理日志和 exemplar 的追踪标识未能匹配，请核对近 30 分钟受控样本'
  'Tempo 未返回匹配的 MQTT 和处理器追踪，请检查 IotInfraTempoLiveTracesExceeded 及采样策略'
  '从 Tempo 跳转 Loki 后未能核对同一条日志，请核对数据源模板'
)
for result in ok device_error; do
  furthest=0
  file=success
  trace=${P3_SUCCESS_TRACE_ID:-}
  if [[ $result == device_error ]]; then
    file=failure
    trace=${P3_FAILURE_TRACE_ID:-}
  fi
  until verify "$result" "$work/$file" "$trace" 2>/dev/null; do
    (( SECONDS < deadline )) || fail "$result ${pending[furthest]}"
    sleep 3
  done
  echo "$result 的受控消息已通过 Grafana 三向核查"
done
[[ $(<"$work/id-ok") != "$(<"$work/id-device_error")" ]] || fail "成功和拒绝错误地共用追踪"
echo "冷柜上报成功与物模型拒绝分别具有独立证据"
