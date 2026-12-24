# 脚本执行池 script 值班入口

## 定位

打开 Grafana `iot-script`，按告警的环境和集群选择数据源。对照发布与配置变更时间，先看抓取状态，再区分业务降级、依赖不可用和资源饱和。

```promql
up{service="script"}
```

本地 compose 默认管理端口如下。线上在获授权的管理网络检查对应实例的 `/healthz`、`/readyz` 和 `/metrics`。

```bash
curl --fail --silent --show-error http://127.0.0.1:19110/readyz
curl --fail --silent --show-error http://127.0.0.1:19111/readyz
```

按 p0、p1 顺序核对各池。执行子进程连续三次启动失败时副本不就绪，一次成功即恢复。product 不参与就绪判定，已缓存脚本仍能执行。

在 Loki 选取告警窗口，按 `trace_id` 跳转到 Tempo 核对慢请求与错误。缺少链路时用实例和相邻时间的日志定位。禁止向工单粘贴明文消息、凭据或租户数据。

```logql
{service_name=~"script(-p[01])?"} | level=~"WARN|ERROR"
```

## 恢复

先修复依赖或撤销引发异常的配置，检查新旧版本协议和存储兼容性。需要回滚时逐个实例恢复上一兼容镜像，观察就绪和错误率后再继续。生产数据库迁移只前滚。

保留故障窗口及恢复后至少一个完整告警窗口的数据。确认目标仍被抓取、业务流量已恢复、相关计数没有新增或时延已回落，再关闭事件。SLO 的长窗口可能晚于业务恢复。

## 区分故障边界

按看板实例和图例中的池名过滤。单池不可用时查调用方的 [processor](../processor/iot-script-runner-unavailable.md) 与 [command](../command/iot-script-runner-unavailable.md)。在 Tempo 中用 `script.Execute` 和 `script.LoadSource` 区分回源、排队与执行。

服务端熔断 30 秒后自行探测。需要长期隔离时，用受控 WARN 日志确认租户、产品、版本和入口函数，分别核对两个调用方的人工干预状态。禁止直接在运维终端执行租户脚本或把源码与输入复制到工单。

## 告警索引

| 告警 | 级别 | 现象 |
|---|---|---|
| [`IotScriptAvailabilityBudgetBurn`](iot-script-availability-budget-burn.md) | critical / warning | 脚本内部接口的可用性预算超标 |
| [`IotScriptLatencyBudgetBurn`](iot-script-latency-budget-burn.md) | critical / warning | 批量脚本调用 250 毫秒时延预算超标 |
| [`IotScriptCircuitOpen`](iot-script-circuit-open.md) | warning | 脚本服务端熔断打开 |
| [`IotScriptTenantBusy`](iot-script-tenant-busy.md) | warning | 单租户脚本并发或排队超出配额 |
| [`IotScriptOverloaded`](iot-script-overloaded.md) | warning | 脚本执行池连续过载 |
| [`IotScriptSourceUnavailable`](iot-script-source-unavailable.md) | warning | 脚本源码回源连续失败 |
| [`IotScriptSourceMismatch`](iot-script-source-mismatch.md) | critical | 脚本源码与版本或摘要不一致 |
| [`IotScriptWorkerCrash`](iot-script-worker-crash.md) | warning | 脚本执行子进程异常退出 |
| [`IotScriptWorkerStartFailing`](iot-script-worker-start-failing.md) | warning | 脚本执行子进程持续启动失败 |
| [`IotScriptPodRestarting`](iot-script-pod-restarting.md) | critical | 脚本副本半小时内至少重启两次 |
| [`IotScriptInternalCallsDenied`](iot-script-internal-calls-denied.md) | warning | 脚本内部服务出现调用拒绝 |

[服务设计](../../../design/script.md) · [SLO](../../../../deploy/observability/slo/script.yaml) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml)
