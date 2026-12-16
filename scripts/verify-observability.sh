#!/usr/bin/env bash
# 可观测性关联链路验证（make verify-obs，改动记录 0019；OBS-50、设计文档 §10 P0 验收）。
#
# 向 demo profile 中的示例服务 obsdemo 发送带 traceparent 的 REST 请求，然后经 Grafana 的数据源代理
# （即在 Grafana 中点击跳转时实际走的路径）逐项验证：
#   1. Grafana 数据源 health 正常，关联配置齐全：Prometheus exemplar → Tempo、Loki 派生字段 → Tempo、
#      Tempo → Loki（tracesToLogsV2）/ Prometheus（tracesToMetrics、serviceMap）；
#   2. Prometheus 中 gRPC、HTTP 与业务延迟直方图都带 exemplar，trace_id 来自本次发出的请求；
#   3. 该 trace 在 Tempo 中可查，包含 obsdemo 的 HTTP、gRPC 与业务 span；
#   4. 用 Tempo 数据源 tracesToLogsV2 的查询模板，在 Loki 中按该 trace_id 查到 obsdemo 的日志，
#      且日志带 trace_id 字段（Loki 派生字段据此跳回 Tempo）；
#   5. Tempo metrics_generator 的 span-metrics 与 service-graph 已写入 Prometheus（Tempo → 指标跳转与 serviceMap 所用的查询）。
#
# 依赖：bash、curl、jq；本地全栈已由 make up 启动（含 demo profile）。
# 环境变量：
#   ENV_FILE        口令与端口文件，默认 deploy/compose/.env
#   VERIFY_TIMEOUT  数据源就绪及异步链路（抓取、尾部采样、日志采集）的重试时限，默认每项 180 秒
#   VERIFY_REQUESTS 发送的请求数，默认 30
set -Eeuo pipefail

cd "$(dirname "$0")/.."

ENV_FILE=${ENV_FILE:-deploy/compose/.env}
VERIFY_TIMEOUT=${VERIFY_TIMEOUT:-180}
VERIFY_REQUESTS=${VERIFY_REQUESTS:-30}
readonly SERVICE=obsdemo

for bin in curl jq; do
  command -v "$bin" >/dev/null || {
    echo "✗ 需要 ${bin}" >&2
    exit 1
  }
done
if [[ ! -f $ENV_FILE ]]; then
  echo "✗ 未找到 ${ENV_FILE}，请先执行 make up" >&2
  exit 1
fi
# .env 只包含 KEY=VALUE（值不含空格与引号），可直接作为 shell 变量载入
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

host=${IOT_BIND_ADDR:-127.0.0.1}
[[ $host == 0.0.0.0 ]] && host=127.0.0.1
grafana="http://${host}:${IOT_GRAFANA_PORT}"
demo="http://127.0.0.1:${IOT_DEMO_HTTP_PORT}"
demo_admin="http://127.0.0.1:${IOT_DEMO_ADMIN_PORT}"

# 临时文件放在仓库的 tmp/ 下（AGENTS.md §2.5），退出时删除
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/verify-obs.XXXXXX")
trap 'rm -rf "$work"' EXIT
sent="$work/sent-trace-ids"
: >"$sent"

passed=0
failed=0
failures=()

# check 执行一项检查：输出写入临时日志，失败时打印日志末尾。
check() {
  local name=$1
  shift
  local log="$work/check.log"
  if "$@" >"$log" 2>&1; then
    printf '  \033[32m✓\033[0m %s\n' "$name"
    sed 's/^/      /' "$log" | tail -n 6
    passed=$((passed + 1))
  else
    printf '  \033[31m✗\033[0m %s\n' "$name"
    sed 's/^/      /' "$log" | tail -n 30
    failed=$((failed + 1))
    failures+=("$name")
  fi
}

# eventually 在 VERIFY_TIMEOUT 秒内反复执行命令直到成功（用于异步链路）；只保留最后一次的输出。
eventually() {
  local deadline=$((SECONDS + VERIFY_TIMEOUT)) out="$work/eventually.out"
  until "$@" >"$out" 2>&1; do
    if ((SECONDS >= deadline)); then
      cat "$out"
      echo "等待 ${VERIFY_TIMEOUT}s 后仍未满足：$*"
      return 1
    fi
    sleep 5
  done
  cat "$out"
}

rand_hex() {
  head -c "$1" /dev/urandom | od -An -tx1 | tr -d ' \n'
}

# gf 以管理员身份请求 Grafana API（路径以 / 开头），其余参数透传给 curl。
gf() {
  local path=$1
  shift
  curl -sf --max-time 20 -u "${IOT_GRAFANA_ADMIN_USER}:${IOT_GRAFANA_ADMIN_PASSWORD}" "$@" "${grafana}${path}"
}

# ---------------------------------------------------------------------------
# 1. 前置：示例服务就绪；Grafana 数据源 health 与关联配置
# ---------------------------------------------------------------------------
check_demo_ready() {
  curl -sf --max-time 5 "${demo_admin}/readyz"
}

check_datasource_health() {
  local uid code body="$work/datasource-health.json" fails=0
  for uid in prometheus loki tempo; do
    # 插件的消息可能包含上游地址或凭据，只输出数据源和 HTTP 状态。
    : >"$body" || return 1
    if code=$(gf "/api/datasources/uid/${uid}/health" -o "$body" -w '%{http_code}') &&
      [[ $code == 200 ]] && jq -es 'length == 1 and .[0].status == "OK"' "$body" >/dev/null 2>&1; then
      echo "ok   ${uid} HTTP ${code}"
    else
      [[ $code =~ ^[0-9]{3}$ ]] || code=000
      echo "FAIL ${uid} HTTP ${code}"
      fails=$((fails + 1))
    fi
  done
  ((fails == 0))
}

# expect_ds 校验数据源 uid 的配置满足 jq 布尔表达式。
expect_ds() {
  local uid=$1 desc=$2 expr=$3 json
  json=$(gf "/api/datasources/uid/${uid}")
  if jq -e "$expr" <<<"$json" >/dev/null; then
    echo "ok   ${uid}: ${desc}"
  else
    echo "FAIL ${uid}: ${desc}；jsonData=$(jq -c .jsonData <<<"$json")"
    return 1
  fi
}

check_datasource_links() {
  local fails=0
  expect_ds prometheus "exemplar 的 trace_id 跳转 Tempo" \
    '[.jsonData.exemplarTraceIdDestinations[]? | select(.name == "trace_id" and .datasourceUid == "tempo")] | length > 0' ||
    fails=$((fails + 1))
  expect_ds loki "派生字段 trace_id（structured metadata）跳转 Tempo" \
    '[.jsonData.derivedFields[]? | select(.matcherType == "label" and .matcherRegex == "trace_id" and .datasourceUid == "tempo")] | length > 0' ||
    fails=$((fails + 1))
  expect_ds tempo "追踪跳转 Loki（按 trace_id 过滤）" \
    '.jsonData.tracesToLogsV2.datasourceUid == "loki" and (.jsonData.tracesToLogsV2.query | contains("__trace.traceId"))' ||
    fails=$((fails + 1))
  expect_ds tempo "追踪跳转 Prometheus（span-metrics）" \
    '.jsonData.tracesToMetrics.datasourceUid == "prometheus" and (.jsonData.tracesToMetrics.queries | length > 0)' ||
    fails=$((fails + 1))
  expect_ds tempo "服务拓扑 serviceMap 读取 Prometheus" '.jsonData.serviceMap.datasourceUid == "prometheus"' ||
    fails=$((fails + 1))
  ((fails == 0))
}

check_demo_dashboard() {
  gf "/api/dashboards/uid/iot-obsdemo" | jq -e '.dashboard.uid == "iot-obsdemo"
    and ([.dashboard.panels[] | .targets[]? | select(.exemplar == true)] | length >= 3)' >/dev/null
}

# ---------------------------------------------------------------------------
# 2. 产生流量：每个请求携带新的 traceparent（采样标志 01），记录 trace_id
# ---------------------------------------------------------------------------
send_traffic() {
  local i tid code ok=0 path body
  local -a args
  for ((i = 0; i < VERIFY_REQUESTS; i++)); do
    tid=$(rand_hex 16)
    args=(-s -o /dev/null -w '%{http_code}' --max-time 10 -H "traceparent: 00-${tid}-$(rand_hex 8)-01")
    case $((i % 3)) in
      0) path="/api/v1/testing/public-echo/verify-${i}" ;;
      1)
        path="/api/v1/testing/echo" body="{\"message\":\"verify-${i}\"}"
        args+=(-X POST -H 'Content-Type: application/json' -H "Authorization: Bearer ${IOT_DEMO_API_TOKEN}" -d "$body")
        ;;
      2)
        # 业务错误：尾部采样全量保留错误追踪
        path="/api/v1/testing/fail" body='{"code":5,"reason":"VERIFY_NOT_FOUND"}'
        args+=(-X POST -H 'Content-Type: application/json' -d "$body")
        ;;
    esac
    code=$(curl "${args[@]}" "${demo}${path}" || true)
    case "$((i % 3)):${code}" in
      0:200 | 1:200 | 2:404)
        echo "$tid" >>"$sent"
        ok=$((ok + 1))
        ;;
      *) echo "请求 ${path} 返回 ${code}" ;;
    esac
  done
  echo "已发送 ${ok}/${VERIFY_REQUESTS} 个请求（PublicEcho / Echo / Fail 轮换）"
  ((ok == VERIFY_REQUESTS))
}

# ---------------------------------------------------------------------------
# 3. Prometheus exemplar（经 Grafana 数据源代理）
# ---------------------------------------------------------------------------
exemplar_query() {
  local query=$1 now
  now=$(date +%s)
  gf "/api/datasources/proxy/uid/prometheus/api/v1/query_exemplars" --get \
    --data-urlencode "query=${query}" --data-urlencode "start=$((now - 900))" --data-urlencode "end=${now}"
}

# exemplar_trace_ids 输出指标 exemplar 中属于本次请求的 trace_id。
exemplar_trace_ids() {
  exemplar_query "$1" | jq -r '.data[]?.exemplars[]?.labels.trace_id // empty' | sort -u | grep -Fxf "$sent"
}

# has_exemplar 要求指标至少有一个 exemplar 的 trace_id 属于本次请求，并输出命中数量。
has_exemplar() {
  local ids
  ids=$(exemplar_trace_ids "$1") || return 1
  echo "$1：命中本次请求的 exemplar $(wc -l <<<"$ids") 个，例如 trace_id=$(head -n1 <<<"$ids")"
}

check_demo_target_up() {
  local out
  out=$(gf "/api/datasources/proxy/uid/prometheus/api/v1/query" --get \
    --data-urlencode "query=up{job=\"iot-demo\",service=\"${SERVICE}\"}")
  jq -e '[.data.result[] | select(.value[1] == "1")] | length > 0' <<<"$out" >/dev/null || {
    echo "$out"
    return 1
  }
  echo "up{job=\"iot-demo\"} = 1"
}

# ---------------------------------------------------------------------------
# 4. Tempo：按 exemplar 的 trace_id 查询追踪
# ---------------------------------------------------------------------------
trace_id=""

pick_trace_id() {
  # 优先选同时出现在 gRPC 与 HTTP exemplar 中的 trace_id（从指标的两个入口都能跳到同一条追踪）
  local grpc http
  grpc=$(exemplar_trace_ids 'grpc_server_handling_seconds_bucket{job="iot-demo"}') || return 1
  http=$(exemplar_trace_ids 'iot_http_request_duration_seconds_bucket{job="iot-demo"}' || true)
  trace_id=$(grep -Fxf <(echo "$http") <<<"$grpc" | head -n1 || true)
  [[ -n $trace_id ]] || trace_id=$(head -n1 <<<"$grpc")
  echo "选中 exemplar trace_id=${trace_id}"
}

tempo_trace_complete() {
  local out names
  out=$(gf "/api/datasources/proxy/uid/tempo/api/v2/traces/${trace_id}") || {
    echo "Tempo 尚未返回 trace ${trace_id}"
    return 1
  }
  names=$(jq -r '[.. | objects | select(has("spanId") and has("name")) | .name] | unique | .[]' <<<"$out")
  echo "span：$(tr '\n' ';' <<<"$names")"
  jq -e --arg svc "$SERVICE" '[.. | objects | select(.key? == "service.name") | .value.stringValue] | index($svc) != null' \
    <<<"$out" >/dev/null || {
    echo "trace 中没有 service.name=${SERVICE} 的资源"
    return 1
  }
  grep -Eq '^(GET|POST) /api/v1/testing/' <<<"$names" || {
    echo "缺少 HTTP 服务端 span（方法 + 路由模板）"
    return 1
  }
  grep -Eq '^iot\.testing\.v1\.EchoService/' <<<"$names" || {
    echo "缺少 gRPC span"
    return 1
  }
  grep -Eq "^${SERVICE}\." <<<"$names" || {
    echo "缺少业务子 span"
    return 1
  }
}

# ---------------------------------------------------------------------------
# 5. Loki：按 Tempo 数据源 tracesToLogsV2 的查询模板查询该 trace 的日志
# ---------------------------------------------------------------------------
logs_query=""

build_logs_query() {
  local tmpl
  # check 在 if 中执行，errexit 不生效：取不到模板时必须显式失败，避免空查询被误判为通过
  tmpl=$(gf "/api/datasources/uid/tempo" | jq -r '.jsonData.tracesToLogsV2.query // empty') || return 1
  [[ -n $tmpl ]] || {
    echo "Tempo 数据源未配置 tracesToLogsV2.query"
    return 1
  }
  logs_query=${tmpl//'${__span.tags["service.name"]}'/$SERVICE}
  logs_query=${logs_query//'${__trace.traceId}'/$trace_id}
  echo "模板：${tmpl}"
  echo "查询：${logs_query}"
  [[ $logs_query != *'${'* ]]
}

loki_has_trace_logs() {
  local out now
  now=$(date +%s)
  out=$(gf "/api/datasources/proxy/uid/loki/loki/api/v1/query_range" --get \
    --data-urlencode "query=${logs_query}" --data-urlencode "start=$((now - 900))000000000" \
    --data-urlencode "end=${now}000000000" --data-urlencode "limit=50") || return 1
  local n
  n=$(jq '[.data.result[].values[]] | length' <<<"$out")
  ((n > 0)) || {
    echo "Loki 尚未查到 trace_id=${trace_id} 的日志"
    return 1
  }
  # 派生字段按 trace_id 字段（structured metadata）匹配：每条日志都必须带上同一个 trace_id
  jq -e --arg t "$trace_id" '[.data.result[].stream.trace_id] | all(. == $t)' <<<"$out" >/dev/null || {
    echo "日志的 trace_id 字段与追踪不一致：$(jq -c '[.data.result[].stream.trace_id]' <<<"$out")"
    return 1
  }
  echo "查到 ${n} 条日志：$(jq -r '[.data.result[].values[][1]] | unique | join("；")' <<<"$out")"
}

# ---------------------------------------------------------------------------
# 6. Tempo → Prometheus：span-metrics
# ---------------------------------------------------------------------------
spanmetrics_present() {
  local out
  out=$(gf "/api/datasources/proxy/uid/prometheus/api/v1/query" --get \
    --data-urlencode "query=sum(traces_spanmetrics_calls_total{service=\"${SERVICE}\"})")
  jq -e '(.data.result[0].value[1] // "0" | tonumber) > 0' <<<"$out" >/dev/null || {
    echo "$out"
    return 1
  }
  echo "traces_spanmetrics_calls_total{service=\"${SERVICE}\"} = $(jq -r '.data.result[0].value[1]' <<<"$out")"
}

# servicegraph_present 校验 Tempo service-graph 指标（Grafana serviceMap 所读）包含 obsdemo 的调用边。
servicegraph_present() {
  local out
  out=$(gf "/api/datasources/proxy/uid/prometheus/api/v1/query" --get \
    --data-urlencode "query=sum by (client, server) (traces_service_graph_request_total{server=\"${SERVICE}\"})")
  jq -e '.data.result | length > 0' <<<"$out" >/dev/null || {
    echo "$out"
    return 1
  }
  echo "调用边：$(jq -r '[.data.result[].metric | "\(.client) → \(.server)"] | join("；")' <<<"$out")"
}

# ---------------------------------------------------------------------------
echo ">> 前置"
check "示例服务 ${SERVICE} 就绪" check_demo_ready
check "Grafana 数据源 health 正常" eventually check_datasource_health
check "Grafana 数据源关联配置齐全" check_datasource_links
check "Grafana 示例服务看板已加载（延迟面板开启 exemplar）" eventually check_demo_dashboard
echo ">> 产生流量"
check "向 ${SERVICE} 发送带 traceparent 的 REST 请求" send_traffic
echo ">> 指标 → 追踪 → 日志"
check "Prometheus 抓取 ${SERVICE}（job=iot-demo）" eventually check_demo_target_up
check "gRPC 延迟直方图带本次请求的 exemplar" eventually has_exemplar 'grpc_server_handling_seconds_bucket{job="iot-demo"}'
check "HTTP 延迟直方图带本次请求的 exemplar" eventually has_exemplar 'iot_http_request_duration_seconds_bucket{job="iot-demo"}'
check "业务延迟直方图带本次请求的 exemplar" eventually has_exemplar 'iot_obsdemo_echo_duration_seconds_bucket{job="iot-demo"}'
check "选取 exemplar 的 trace_id" pick_trace_id
if [[ -n $trace_id ]]; then
  check "Tempo 可查到该 trace（HTTP、gRPC、业务 span）" eventually tempo_trace_complete
  check "按 tracesToLogsV2 模板构造 Loki 查询" build_logs_query
  check "Loki 按该 trace_id 查到 ${SERVICE} 的日志" eventually loki_has_trace_logs
fi
check "Tempo span-metrics 写入 Prometheus" eventually spanmetrics_present
check "Tempo service-graph 写入 Prometheus（serviceMap）" eventually servicegraph_present

echo
if ((failed > 0)); then
  printf '\033[31m可观测性关联验证失败：%d 项通过，%d 项失败\033[0m\n' "$passed" "$failed"
  printf '  - %s\n' "${failures[@]}"
  exit 1
fi
printf '\033[32m可观测性关联验证通过：共 %d 项（trace_id=%s）\033[0m\n' "$passed" "$trace_id"
printf '在 Grafana 中查看：%s/explore（Tempo 数据源输入该 trace_id）\n' "$grafana"
