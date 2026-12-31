# 指令下发 command 值班入口

## 定位

打开 Grafana `iot-command`，按告警的环境和集群选择数据源。对照发布与配置变更时间，先看抓取状态，再区分业务降级、依赖不可用和资源饱和。

```promql
up{service="command"}
```

本地 compose 默认管理端口如下。线上在获授权的管理网络检查对应实例的 `/healthz`、`/readyz` 和 `/metrics`。

```bash
curl --fail --silent --show-error http://127.0.0.1:19113/readyz
```

就绪之外须核对两项独立租约。finalize.command 负责终结扫描、意图登记与分区维护，cq-rebuild.command 每分钟采集运行统计并核对离线队列。统计缺失时无法据此判断是否仍有逾期。

在 Loki 选取告警窗口，按 `trace_id` 跳转到 Tempo 核对慢请求与错误。缺少链路时用实例和相邻时间的日志定位。禁止向工单粘贴明文消息、凭据或租户数据。

```logql
{service_name=~"command"} | level=~"WARN|ERROR"
```

## 恢复

先修复依赖或撤销引发异常的配置，检查新旧版本协议和存储兼容性。需要回滚时逐个实例恢复上一兼容镜像，观察就绪和错误率后再继续。生产数据库迁移只前滚。

保留故障窗口及恢复后至少一个完整告警窗口的数据。确认目标仍被抓取、业务流量已恢复、相关计数没有新增或时延已回落，再关闭事件。SLO 的长窗口可能晚于业务恢复。

## 下发与回执

1. 按受控日志中的 mid 关联 `command.dispatch` 和创建请求，区分首次下发、补发、重试、扫描及 connector 的写出结果。存储的 WRITTEN 只证明写出，不能替代设备应答。
2. 对照 [scheduler](../scheduler/README.md) 的登记与投递和 [connector](../connector/README.md) 的会话与订阅状态。结果未知时不得直接重发可能有副作用的操作。
3. 设备不应答产生的同步超时和列表查询的 TIMEOUT 不计可用性错误。时延预算只统计在线设备首次请求路径的写出。终结及时率按有运行统计样本的时间计算，统计缺失单独告警。

## 告警索引

| 告警 | 级别 | 现象 |
|---|---|---|
| [`IotCommandApiAvailabilityBudgetBurn`](iot-command-api-availability-budget-burn.md) | critical / warning | 指令北向接口可用性预算超标 |
| [`IotCommandOverdue`](iot-command-overdue.md) | critical | 超过截止时间 90 秒的指令仍未终结 |
| [`IotCommandStatsMissing`](iot-command-stats-missing.md) | warning | 指令运行统计连续五分钟缺失 |
| [`IotCommandResendDegraded`](iot-command-resend-degraded.md) | warning | 状态补发降级或非 retry 意图等待过久 |
| [`IotCommandRetryBacklog`](iot-command-retry-backlog.md) | warning | 指令重试登记积压超过一分钟 |
| [`IotCommandTimerQuotaExceeded`](iot-command-timer-quota-exceeded.md) | warning | 指令定时器达到租户配额 |
| [`IotCommandTimerIntentQuarantined`](iot-command-timer-intent-quarantined.md) | warning | scheduler 拒绝指令定时器内容 |
| [`IotCommandRrpcTimeoutWriteFailed`](iot-command-rrpc-timeout-write-failed.md) | warning | 同步等待结束时 TIMEOUT 写入失败 |
| [`IotCommandQueueLengthHigh`](iot-command-queue-length-high.md) | warning | 离线队列超过一百万条 |
| [`IotCommandQueueRebuildFailing`](iot-command-queue-rebuild-failing.md) | warning | 离线队列重建失败或代标记长期未就绪 |
| [`IotCommandDeliveryUnknown`](iot-command-delivery-unknown.md) | warning | 下发结果未知的指令十分钟内超过 100 条 |
| [`IotCommandReplyUnmatchedSpike`](iot-command-reply-unmatched-spike.md) | warning | 无法归属的设备应答同时超过 100 条和 20% |
| [`IotCommandConsumerLagHigh`](iot-command-consumer-lag-high.md) | warning | 指令消费者积压超过一万条 |
| [`IotCommandOutboxLagHigh`](iot-command-outbox-lag-high.md) | warning | command 的 outbox 最旧记录滞后超过 60 秒 |
| [`IotCommandOutboxQuarantined`](iot-command-outbox-quarantined.md) | warning | command 的 outbox 存在隔离记录 |
| [`IotCommandPartitionShortage`](iot-command-partition-shortage.md) | critical | 指令、广播或任务执行表未来分区少于两个月 |
| [`IotCommandPartmanStalled`](iot-command-partman-stalled.md) | warning | 指令分区维护长时间没有成功 |
| [`IotCommandDlqMessages`](iot-command-dlq-messages.md) | warning | 指令消费者新增死信 |
| [`IotScriptRunnerUnavailable`](iot-script-runner-unavailable.md) | warning | command 调用脚本执行池受阻 |
| [`IotScriptCircuitOpen`](iot-script-circuit-open.md) | warning | command 对脚本版本打开熔断或多次标记疑似 |

[服务设计](../../../design/command.md) · [SLO](../../../../deploy/observability/slo/command.yaml) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml)

## P3 交接与告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [command.rules.yaml](../../../../deploy/observability/prometheus/rules/command.rules.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotCommandRuleDispatchConflict](iot-command-rule-dispatch-conflict.md) | critical | 安全值班 | 规则命令的意图摘要或代次不一致 |
