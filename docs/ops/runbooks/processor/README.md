# 上行处理 processor 值班入口

## 定位

打开 Grafana `iot-processor`，按告警的环境和集群选择数据源。对照发布与配置变更时间，先看抓取状态，再区分业务降级、依赖不可用和资源饱和。

```promql
up{service="processor"}
```

本地 compose 默认管理端口如下。线上在获授权的管理网络检查对应实例的 `/healthz`、`/readyz` 和 `/metrics`。

```bash
curl --fail --silent --show-error http://127.0.0.1:19112/readyz
```

就绪要求 NATS 连接正常且消费者已启动，因熔断暂停仍然就绪。恢复时先查暂停原因和最小缓冲时长，勿以批量重启替代恢复依赖。

在 Loki 选取告警窗口，按 `trace_id` 跳转到 Tempo 核对慢请求与错误。缺少链路时用实例和相邻时间的日志定位。禁止向工单粘贴明文消息、凭据或租户数据。

```logql
{service_name=~"processor"} | level=~"WARN|ERROR"
```

## 恢复

先修复依赖或撤销引发异常的配置，检查新旧版本协议和存储兼容性。需要回滚时逐个实例恢复上一兼容镜像，观察就绪和错误率后再继续。生产数据库迁移只前滚。

保留故障窗口及恢复后至少一个完整告警窗口的数据。确认目标仍被抓取、业务流量已恢复、相关计数没有新增或时延已回落，再关闭事件。SLO 的长窗口可能晚于业务恢复。

## 跟踪单批消息

在 Tempo 比较 `processor.HandleBatch` 的 `processor.Decode`、`processor.Publish` 和 `processor.ScheduleTimers`。处理时延从原始 receive_time 开始，含排队和转存的等待。已确认的业务错误和尽力投递失败不能由重复消费自动修复。

先核对 [data 写入熔断](../data/iot-data-writer-circuit-open.md)、EVENTS 水位和 SCRIPT_RETRY，再核对暂停与积压。Alertmanager 会在根因告警期间抑制相应下游通知，实际状态仍可在 Prometheus 查询。

## 告警索引

| 告警 | 级别 | 现象 |
|---|---|---|
| [`IotProcessorLatencyBudgetBurn`](iot-processor-latency-budget-burn.md) | critical / warning | 上行事件处理的一秒时延预算超标 |
| [`IotProcessorApiAvailabilityBudgetBurn`](iot-processor-api-availability-budget-burn.md) | critical / warning | 脚本熔断管理接口可用性预算超标 |
| [`IotProcessorConsumerLagHigh`](iot-processor-consumer-lag-high.md) | warning | 单个上行分区待拉取消息超过 10 万 |
| [`IotProcessorUplinkPaused`](iot-processor-uplink-paused.md) | warning | 上行或受 EVENTS 影响的消费者暂停拉取 |
| [`IotProcessorDebounceDegraded`](iot-processor-debounce-degraded.md) | warning | 离线防抖登记降级 |
| [`IotProcessorTimerSessionDegraded`](iot-processor-timer-session-degraded.md) | warning | 防抖到期复核会话读取失败 |
| [`IotProcessorSchedulerCircuitOpen`](iot-processor-scheduler-circuit-open.md) | warning | 上行处理侧调度熔断打开 |
| [`IotProcessorProductCircuitOpen`](iot-processor-product-circuit-open.md) | warning | processor 的产品配置熔断打开 |
| [`IotScriptRunnerUnavailable`](iot-script-runner-unavailable.md) | warning | processor 调用脚本执行池受阻 |
| [`IotScriptCircuitOpen`](iot-script-circuit-open.md) | warning | processor 对脚本版本打开熔断或多次标记疑似 |
| [`IotProcessorScriptTenantOverloaded`](iot-processor-script-tenant-overloaded.md) | warning | 租户脚本过载持续转存 |
| [`IotProcessorScriptRetryBufferLow`](iot-processor-script-retry-buffer-low.md) | critical | 脚本重试缓冲不足 10 分钟且可用容量低于 45% |
| [`IotProcessorDedupUnavailable`](iot-processor-dedup-unavailable.md) | warning | 上行去重窗口持续不可用 |
| [`IotProcessorScriptOverrideStale`](iot-processor-script-override-stale.md) | warning | 脚本人工干预同步持续失败 |
| [`IotProcessorAuditResultFailing`](iot-processor-audit-result-failing.md) | warning | 脚本人工干预结果审计写入失败 |

[服务设计](../../../design/processor.md) · [SLO](../../../../deploy/observability/slo/processor.yaml) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml)

## P3 交接与告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [processor.rules.yaml](../../../../deploy/observability/prometheus/rules/processor.rules.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotProcessorRulePointMissing](iot-processor-rule-point-missing.md) | critical | 平台值班 | 切换后的规则样本缺少资格标记 |
| [IotProcessorPlanPressure](iot-processor-plan-pressure.md) | critical / warning | 平台值班 | 上行计划分区需限制新输入或上行计划分区需停止新接入 |
| [IotProcessorIngestProofFailure](iot-processor-ingest-proof-failure.md) | critical | 平台值班 | 上行决定的保护或校验失败 |
