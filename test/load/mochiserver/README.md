# 模拟器单机容量验证

这个对端用于 [SIM-2](../../../docs/design/device-sdk.md) 的隔离验证。它只监听回环地址，允许任意凭据，记录每次建立 MQTT 会话的时间。平台应答由本进程模拟，校时也读取本进程中的会话时间。需要真实网关、认证、数据落库或故障注入时，使用[链路压测流程](../../../docs/ops/load-test.md)。

## 执行

从仓库根目录使用 Bash 启动。Linux 需要足够的本地端口与文件描述符。10 万台时，模拟器的文件描述符软上限至少为 111024。对端在另一个进程中运行，也需要容纳 10 万个连接。检查本机空闲资源，避免与其他压测共用 CPU。示例中的核心编号对应 8 核 16 线程、相邻两个编号为同一物理核的机器，可按 `lscpu --extended=CPU,CORE` 调整。

```bash
set -euo pipefail
mkdir -p "$PWD/tmp"
work=$(mktemp -d "$PWD/tmp/simulator-capacity.XXXXXXXX")
export TMPDIR="$work" GOTMPDIR="$work"
go build -o "$work/peer" ./test/load/mochiserver
go build -o "$work/simulator" ./apps/simulator/cmd/simulator

(
  cd "$work"
  GOMAXPROCS=2 taskset -c 8,10 ./peer --dir fixture \
    --devices 100000 --rate 10000 --duration 10m --connect-rate 1000 \
    --margin 20s --hold 2m5s --reconnect-over 2m >peer.log 2>&1 &
  peer=$!
  trap 'kill -TERM "$peer" 2>/dev/null || true; wait "$peer" || true' EXIT
  until test -s fixture/config.yaml; do
    kill -0 "$peer"
    sleep 0.1
  done
  export IOT_SIMULATOR_MEMORY_LIMIT_BYTES=4093640704
  args=(--config fixture/config.yaml --scenario fixture/scenario.yaml)
  ./simulator validate "${args[@]}"
  rc=0
  LC_ALL=C GOMAXPROCS=4 /usr/bin/time -v -o process.txt taskset -c 0,2,4,6 \
    ./simulator run "${args[@]}" --run-id trial >result.json || rc=$?
  ./simulator report --run fixture/trial >report.json || rc=$?
  exit "$rc"
)
```

首次试跑可以把对端参数换成 `--devices 120 --rate 120 --duration 16s --connect-rate 120 --margin 1s --hold 2s --reconnect-over 2s`。每次使用新的 `--dir`。对端在生成凭据、元数据和场景后写出配置，启用随机回环端口，默认关闭模拟器管理端口。省略 `--dir` 时只启动监听。

## 判读

- 示例给 Go 设置 3904 MiB 内存软上限，为运行时和其他驻留内存保留空间。最终按模拟器进程的 RSS 峰值验收。最近的实测见[模拟器改动记录](../../../docs/0161-p2-simulator.md)。
- 对端按基线配比分配产品、MQTT 版本和报文类型。由于没有真实的北向下发，所有指令应答份额均由补足报文承担。10 万台中 1 万台使用 MQTT 3.1.1，另有 1 万台使用透传帧。
- 计量阶段持续 10 分钟，经过三分之一时同时向每组 30% 的设备发出 `reset`。每台设备按指定的 `--hold` 至少离线 125 秒，留出执行断开动作的时间。`--reconnect-over` 把此后的拨号分散在 120 秒内。取值为 0 时各设备等待固定时长，`--hold 0` 且不设置重连区间时取消断开动作。
- `$work/report.json` 的 `valid` 应为真。核对 `minutes` 每分钟 60 万条上下浮动不超过 1%，`schedule_lag_p99_ms` 不超过 100，最终 `connected` 为 10 万，`unexpected_disconnects` 为 0。`total` 汇总计量阶段，`groups` 分别列出各阶段。成功率为应答码 200 的数量除以已确认且要求应用应答的数量，补足的指令应答不计入分母。
- `$work/process.txt` 只统计模拟器进程。`Maximum resident set size` 应不超过 4194304 KiB。CPU 上限为 4 核。检查 `$work/fixture/trial/shard-0/connections.jsonl.gz`，选中设备的最早恢复时间减去最后断开时间应至少为 120 秒。
- 退出码 4 表示运行无效。检查 `checks` 与对端日志，再核对进程资源和连接记录。核查结束后删除本次工作目录，合成凭据与报告均不提交到仓库。

对完整的 10 万台示例，可以用 Python 3 复核进程峰值和断开的重叠时长。跨阶段写出的报文按所有阶段求和。

```bash
python3 - "$work" <<'PY'
import gzip
import json
import re
import sys
from pathlib import Path

root = Path(sys.argv[1])
r = json.loads((root / "report.json").read_text())
process = (root / "process.txt").read_text()
rss = int(re.search(r"Maximum resident set size \(kbytes\): (\d+)", process)[1])
cpu = int(re.search(r"Percent of CPU this job got: (\d+)%", process)[1])
down, up = {}, {}
with gzip.open(root / "fixture/trial/shard-0/connections.jsonl.gz") as f:
    for line in f:
        row = json.loads(line)
        device = row["device_id"]
        if row.get("mode") == "reset":
            down[device] = row["t_ms"]
        elif row["event"] == "up" and device in down:
            up.setdefault(device, row["t_ms"])

assert len(down) == len(up) == 30000
overlap = min(up.values()) - max(down.values())
print("RSS KiB", rss, "CPU %", cpu, "同时离线 ms", overlap, "调度 P99 ms", r["schedule_lag_p99_ms"])
assert rss <= 4194304 and cpu <= 400 and overlap >= 120000
assert r["valid"] and r["connected"] == 100000 and r["unexpected_disconnects"] == 0
assert len(r["minutes"]) == 10 and all(594000 <= m["uplink_actual"] <= 606000 for m in r["minutes"])
assert sum(g["sent"] for g in r["groups"]) == sum(g["acked"] for g in r["groups"]) == 6000000
assert r["schedule_lag_p99_ms"] <= 100
PY
```
