#!/usr/bin/env bash
# 离线模拟本地管理端口与 Grafana 代理。不得访问运行中环境，错误分支也必须恢复诊断级别。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
fixture=$(mktemp -d "$PWD/tmp/p3-obs-test.XXXXXX")
trap 'rm -rf "$fixture"' EXIT
export fixture PATH="$fixture:$PATH" ENV_FILE="$fixture/env" VERIFY_TIMEOUT=0
export P3_SUCCESS_MID=019ba570-0000-7000-8000-000000000001
export P3_FAILURE_MID=019ba570-0000-7000-8000-000000000002
export trace_ok=11111111111111111111111111111111 trace_failed=22222222222222222222222222222222
cat >"$ENV_FILE" <<'CFG'
IOT_PROCESSOR_ADMIN_PORT=9090
IOT_GRAFANA_PORT=3000
IOT_GRAFANA_ADMIN_USER=viewer
IOT_GRAFANA_ADMIN_PASSWORD=sensitive-placeholder
CFG

cat >"$fixture/make" <<'SH'
#!/usr/bin/env bash
set -eu
[[ $* == *TestP3ColdChain* && $(<"$fixture/level") == debug ]]
[[ $* == *"COMPOSE_DIR=${fixture#"$PWD"/} COMPOSE_ENV=${ENV_FILE#"$PWD"/} "* ]]
echo '不应暴露日志中的 sensitive-placeholder'
echo P3_SUCCESS_MID=019ba570-0000-7000-8000-000000000003
echo P3_SUCCESS_MID="$P3_SUCCESS_MID"
echo P3_FAILURE_MID="$P3_FAILURE_MID"
[[ $scenario != failed-test ]]
SH
cat >"$fixture/curl" <<'SH'
#!/usr/bin/env bash
set -eu
url=${!#}
[[ $* != *sensitive-placeholder* ]]
mid=$P3_SUCCESS_MID
trace=$trace_ok
result=ok
if [[ $* == *device_error* || $* == *"$trace_failed"* ]]; then
  mid=$P3_FAILURE_MID
  trace=$trace_failed
  result=device_error
fi
case "$url" in
  */loglevel)
    if [[ $* == *PUT* ]]; then
      if [[ $* == *debug* ]]; then echo debug >"$fixture/level"; else echo info >"$fixture/level"; fi
    fi
    printf '{"level":"%s"}\n' "$(<"$fixture/level")" ;;
  */uid/iot-processor)
    printf '{"dashboard":{"panels":[{"targets":[{"exemplar":true,"expr":"iot_processor_messages_total"}]}]}}\n' ;;
  */uid/prometheus)
    echo '{"jsonData":{"exemplarTraceIdDestinations":[{"name":"trace_id","datasourceUid":"tempo"}]}}' ;;
  */uid/loki)
    echo '{"jsonData":{"derivedFields":[{"matcherType":"label","matcherRegex":"trace_id","datasourceUid":"tempo"}]}}' ;;
  */uid/tempo)
    echo '{"jsonData":{"tracesToLogsV2":{"datasourceUid":"loki","query":"{service_name=\"${__span.tags[\"service.name\"]}\"} | trace_id=\"${__trace.traceId}\""}}}' ;;
  */query_exemplars)
    [[ $scenario != missing-exemplar ]] || { echo '{"data":[]}'; exit; }
    printf '{"data":[{"seriesLabels":{"service":"processor","result":"%s"},"exemplars":[{"labels":{"trace_id":"%s"}}]}]}\n' "$result" "$trace" ;;
  */query_range)
    [[ $* == *'service_name="processor"'* && $* != *'${'* ]]
    [[ $scenario != missing-logs ]] || { echo '{"data":{"result":[]}}'; exit; }
    if [[ $* == *'trace_id='* && $scenario == wrong-link ]]; then trace=$trace_failed; fi
    printf '{"data":{"result":[{"stream":{"service_name":"processor","result":"%s","mid":"%s","trace_id":"%s"},"values":[["0","上行信封处理结果"]]}]}}\n' "$result" "$mid" "$trace" ;;
  */traces/*)
    if [[ $scenario == wrong-mid ]]; then mid=$P3_FAILURE_MID; fi
    if [[ $scenario == wrong-status ]]; then result=ok; fi
    if [[ $scenario == no-source ]]; then source=http; else source=mqtt.publish; fi
    printf '{"trace":{"resourceSpans":[
      {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"connector"}}]},"scopeSpans":[{"spans":[{"name":"%s","spanId":"1"}]}]},
      {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"processor"}}]},"scopeSpans":[{"spans":[{"name":"processor.UplinkResult","spanId":"2","attributes":[{"key":"iot.mid","value":{"stringValue":"%s"}},{"key":"iot.result","value":{"stringValue":"%s"}}]}]}]}
    ]}}\n' "$source" "$mid" "$result" ;;
  *) exit 1 ;;
esac
SH
chmod +x "$fixture"/{curl,make}

check() {
  local expected=$1 actual=0
  shift
  echo info >"$fixture/level"
  "$@" >"$fixture/result" 2>&1 || actual=$?
  if [[ $actual != "$expected" || $(<"$fixture/level") != info ]] || grep -q 'sensitive-placeholder' "$fixture/result"; then
    echo "P3 观测核验自测失败，期望退出 $expected，实际 $actual" >&2
    exit 1
  fi
}
script=./scripts/verify-observability-p3.sh
check 0 env scenario=matched "$script"
check 0 env scenario=matched "$script" --capture
check 0 env scenario=matched P3_SUCCESS_TRACE_ID="$trace_ok" P3_FAILURE_TRACE_ID="$trace_failed" "$script"
check 1 env scenario=matched P3_SUCCESS_TRACE_ID="$trace_failed" "$script"
grep -q '标识未能匹配' "$fixture/result"
check 1 env scenario=matched P3_SUCCESS_MID='x"}' "$script"
check 1 env scenario=matched P3_FAILURE_MID="$P3_SUCCESS_MID" "$script"
for scenario in missing-exemplar missing-logs wrong-link wrong-mid wrong-status no-source failed-test; do
  check 1 env scenario="$scenario" "$script" --capture
  case $scenario in
    missing-exemplar) grep -q 'Prometheus 未返回' "$fixture/result" ;;
    missing-logs) grep -q 'Loki 未返回' "$fixture/result" ;;
    wrong-link) grep -q '从 Tempo 跳转 Loki' "$fixture/result" ;;
    wrong-mid|wrong-status|no-source) grep -q IotInfraTempoLiveTracesExceeded "$fixture/result" ;;
  esac
done
echo "P3 受控成功和拒绝链、采集缺失、追踪错配、脱敏及日志级别恢复均通过"
