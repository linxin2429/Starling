#!/usr/bin/env bash
# ADR-0046：在一次性隔离网络中用真实 SQL 和 STMT2 CSV 验证首条告警及 Loki 脱敏。
# 仅要求 Docker 和 Python 3。使用仓库部署版本，不连接开发环境，也不向宿主机暴露端口。
set -euo pipefail

root=$(cd "$(dirname "$0")/../../.." && pwd)
obs="$root/deploy/observability"
mkdir -p "$root/tmp"
work=$(mktemp -d "$root/tmp/reader-alert.XXXXXXXX")
network="starling-$(basename "$work")"
containers=()

cleanup() {
    local status=$?
    if (( ${#containers[@]} )); then
        docker container rm --force --volumes "${containers[@]}" >/dev/null || status=1
    fi
    if [[ -n "${network_id:-}" ]]; then
        docker network rm "$network_id" >/dev/null || status=1
    fi
    rm -rf -- "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
network_id=$(docker network create --internal "$network")

start() {
    local alias=$1 id
    shift
    id=$(docker run --detach --network "$network" --network-alias "$alias" --cpus=1 "$@")
    containers+=("$id")
}

# 关掉自带的 taosKeeper，避免其内部监控写入混入测试实例的日志。
start tdengine --hostname tdengine --memory=2g \
    -e TAOS_FQDN=tdengine -e TAOS_DISABLE_EXPLORER=1 -e TAOS_DISABLE_TAOSX=1 -e TAOS_DISABLE_KEEPER=1 \
    -e TAOS_ADAPTER_LOG_ENABLE_SQL_TO_CSV_LOGGING=true -e TAOS_ADAPTER_LOG_ENABLE_STMT_TO_CSV_LOGGING=true \
    tdengine/tsdb:3.4.3.9
db=${containers[0]}
start loki --memory=384m -v "$obs/loki/loki.yaml:/loki.yaml:ro" \
    grafana/loki:3.6.20 -config.file=/loki.yaml
mkdir "$work/reader"
start otel-collector --memory=256m --user 0:0 \
    -e IOT_COMPOSE_PROJECT=reader-check -e IOT_TAIL_SAMPLING_PERCENT=100 -e IOT_TAIL_SAMPLING_SLOW_MS=1000 \
    -v "$work/reader:/var/log/tdengine-reader:ro" -v "$obs/otel-collector/config.yaml:/collector.yaml:ro" \
    otel/opentelemetry-collector-contrib:0.165.0 --config=/collector.yaml
# 仅加快测试集群的抓取与评估。直接加载生产规则，保留缺失样本和首次写入的真实行为。
cat > "$work/prometheus.yaml" <<'YAML'
global:
  scrape_interval: 3s
  evaluation_interval: 3s
rule_files:
  - /etc/prometheus/rules/data.rules.yaml
scrape_configs:
  - job_name: otel-tdengine-reader
    static_configs:
      - targets: ["otel-collector:8889"]
YAML
start prometheus --memory=384m -v "$obs/prometheus:/etc/prometheus:ro" \
    -v "$work/prometheus.yaml:/reader-test.yaml:ro" prom/prometheus:v3.16.0 --config.file=/reader-test.yaml

for endpoint in 127.0.0.1:6041/metrics otel-collector:13133/ prometheus:9090/-/ready loki:3100/ready; do
    docker exec "$db" curl --retry-all-errors --retry 40 --retry-delay 1 --max-time 3 \
        --silent --fail --output /dev/null "http://$endpoint"
done

# SQL 与 STMT2 必须经过 WebSocket 适配器。仅复制本次生成的 CSV，文件内含测试数据。
docker exec "$db" taos -s 'CREATE DATABASE reader_check VGROUPS 1' >/dev/null
for mode in stmt2 taosc; do
    docker exec "$db" timeout 30s taosBenchmark -X ws://127.0.0.1:6041 \
        -d reader_check -v 1 -t 1 -n 1 -r 1 -T 1 -I "$mode" -y -Q >/dev/null
done

python3 - "$db" "$work/reader" <<'PY'
import json
import pathlib
import subprocess
import sys
import threading
import time

db, destination = sys.argv[1], pathlib.Path(sys.argv[2])


def run(*args):
    return subprocess.check_output(["docker", "exec", db, *args], timeout=10)


def eventually(description, check):
    deadline = time.monotonic() + 60
    while not check():
        if time.monotonic() > deadline:
            sys.exit("等待超时：" + description)
        threading.Event().wait(1)


def csv_ready():
    for kind in ("Sql", "Stmt"):
        pattern = f"/var/log/taos/taosadapter{kind}_*.csv"
        # 适配器异步刷盘。只复制同时含有普通读写与三类 STMT 操作的完整样本。
        raw = run("sh", "-c", f"cat {pattern} 2>/dev/null || true")
        tokens = (b"select ", b"insert ") if kind == "Sql" else (b",prepare,", b",bind,", b",exec,")
        if any(token not in raw.lower() for token in tokens):
            return False
    return True


def alerts_ready():
    data = json.loads(run("curl", "-fsS", "http://prometheus:9090/api/v1/alerts"))
    alerts = [a["labels"] for a in data["data"]["alerts"]
              if a["state"] == "firing" and a["labels"]["alertname"] == "IotDataReaderAdapterWrite"]
    return {a["operation"] for a in alerts if a["severity"] == "critical"
            and a["service"] == "data" and a["team"] == "security"} == {"insert", "stmt"}


def logs_ready():
    data = json.loads(run("curl", "-fsSG", "http://loki:3100/loki/api/v1/query_range",
                          "--data-urlencode", 'query={service_name="tdengine-reader-adapter"}'))
    counts = {"insert": 0, "stmt": 0}
    for stream in data["data"]["result"]:
        for value in stream["values"]:
            if value[1] != "tdengine reader write record" or "reader_check" in str(stream):
                sys.exit("Loki 中存在未脱敏的日志")
            counts[stream["stream"]["operation"]] += 1
    if counts["insert"] > 1 or counts["stmt"] > 3:
        sys.exit("出现重复或非写入日志")
    return counts == {"insert": 1, "stmt": 3}


eventually("适配器 SQL 和 STMT2 日志", csv_ready)
for kind in ("Sql", "Stmt"):
    name = run("sh", "-c", f"ls /var/log/taos/taosadapter{kind}_*.csv | tail -1").decode().strip()
    (destination / pathlib.Path(name).name).write_bytes(run("cat", name))
eventually("首次 INSERT 和 STMT 告警", alerts_ready)
eventually("脱敏日志数量和正文", logs_ready)
print("读实例告警通过：INSERT 和 STMT 告警均为 firing，Loki 只有 4 条脱敏记录。")
PY
