#!/usr/bin/env bash
# 用 curl 替身跑完整验证流程，覆盖数据源启动窗口，不读取真实凭据或访问本地服务。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp
fixture=$(mktemp -d "$PWD/tmp/verify-obs-test.XXXXXX")
trap 'rm -rf -- "$fixture"' EXIT
export fixture PATH="$fixture:$PATH" ENV_FILE="$fixture/env" VERIFY_REQUESTS=1
cat >"$ENV_FILE" <<'ENV'
IOT_GRAFANA_ADMIN_USER=observer
IOT_GRAFANA_ADMIN_PASSWORD=private-marker
IOT_GRAFANA_PORT=3000
IOT_DEMO_HTTP_PORT=18080
IOT_DEMO_ADMIN_PORT=18081
ENV

# 让重试立即返回，若实现无限重试由外层超时阻断。
cat >"$fixture/sleep" <<'SH'
#!/usr/bin/env bash
echo retry >>"$fixture/retries"
SH
cat >"$fixture/curl" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
url=${!#}
case "$url" in
  */readyz) echo ok ;;
  */api/datasources/uid/*/health)
    while [[ $1 != -o ]]; do shift; done
    body=$2
    uid=${url%/health}
    uid=${uid##*/}
    echo "$uid" >>"$fixture/checks"
    case "$scenario:$uid" in
      retry:prometheus)
        if [[ ! -s $fixture/retries ]]; then echo 404; exit 22; fi ;;
      missing:prometheus) echo 404; exit 22 ;;
      unreachable:loki) echo 000; exit 28 ;;
      unhealthy:tempo) echo '{"status":"ERROR","message":"private-marker"}' >"$body"; echo 200; exit 0 ;;
      empty:tempo) echo 200; exit 0 ;;
    esac
    echo '{"status":"OK","message":"private-marker"}' >"$body"
    echo 200 ;;
  */uid/prometheus) echo '{"jsonData":{"exemplarTraceIdDestinations":[{"name":"trace_id","datasourceUid":"tempo"}]}}' ;;
  */uid/loki) echo '{"jsonData":{"derivedFields":[{"matcherType":"label","matcherRegex":"trace_id","datasourceUid":"tempo"}]}}' ;;
  */uid/tempo) echo '{"jsonData":{"tracesToLogsV2":{"datasourceUid":"loki","query":"${__trace.traceId}"},"tracesToMetrics":{"datasourceUid":"prometheus","queries":[{}]},"serviceMap":{"datasourceUid":"prometheus"}}}' ;;
  */dashboards/uid/iot-obsdemo) echo '{"dashboard":{"uid":"iot-obsdemo","panels":[{"targets":[{"exemplar":true},{"exemplar":true},{"exemplar":true}]}]}}' ;;
  */public-echo/*)
    [[ $* =~ traceparent:\ 00-([a-f0-9]{32})- ]]
    echo "${BASH_REMATCH[1]}" >"$fixture/trace"
    echo 200 ;;
  */query_exemplars) printf '{"data":[{"exemplars":[{"labels":{"trace_id":"%s"}}]}]}\n' "$(cat "$fixture/trace")" ;;
  */query) echo '{"data":{"result":[{"value":[0,"1"],"metric":{"client":"test","server":"obsdemo"}}]}}' ;;
  */traces/*) echo '[{"key":"service.name","value":{"stringValue":"obsdemo"}},{"spanId":1,"name":"GET /api/v1/testing/test"},{"spanId":2,"name":"iot.testing.v1.EchoService/Get"},{"spanId":3,"name":"obsdemo.test"}]' ;;
  */query_range) printf '{"data":{"result":[{"stream":{"trace_id":"%s"},"values":[["0","test"]]}]}}\n' "$(cat "$fixture/trace")" ;;
  *) exit 1 ;;
esac
SH
chmod +x "$fixture"/{curl,sleep}

check_result() {
  local scenario=$1 want=$2 code=$3 limit=0 rc=0
  [[ $scenario != retry ]] || limit=30
  : >"$fixture/retries"
  : >"$fixture/checks"
  scenario=$scenario VERIFY_TIMEOUT=$limit timeout 15 ./scripts/verify-observability.sh >"$fixture/log" 2>&1 || rc=$?
  if [[ $rc != "$want" ]] || ! grep -Fq "$code" "$fixture/log" || grep -Fq private-marker "$fixture/log"; then
    echo "✗ verify-obs $scenario（期望退出 $want，实际 $rc，检查状态与凭据泄露）" >&2
    exit 1
  fi
  echo "  ✓ $scenario $code"
}

echo ">> verify-observability.sh 数据源就绪与日志自测"
check_result retry 0 'ok   prometheus HTTP 200'
[[ $(wc -l <"$fixture/retries") == 1 && $(paste -sd, "$fixture/checks") == prometheus,loki,tempo,prometheus,loki,tempo ]]
check_result missing 1 'FAIL prometheus HTTP 404'
check_result unreachable 1 'FAIL loki HTTP 000'
check_result unhealthy 1 'FAIL tempo HTTP 200'
check_result empty 1 'FAIL tempo HTTP 200'
