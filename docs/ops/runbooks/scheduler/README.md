# 定时器 scheduler 值班入口

## 定位

打开 Grafana `iot-scheduler`，按告警的环境和集群选择数据源。对照发布与配置变更时间，先看抓取状态，再区分业务降级、依赖不可用和资源饱和。

```promql
up{service="scheduler"}
```

本地 compose 默认管理端口如下。线上在获授权的管理网络检查对应实例的 `/healthz`、`/readyz` 和 `/metrics`。

```bash
curl --fail --silent --show-error http://127.0.0.1:19106/readyz
```

就绪只检查登记用的 PostgreSQL 连接池。投递还依赖平台账号、NATS KV 和 TIMERS，出现积压时须单独确认 16 个分片的持有者及投递水位。

在 Loki 选取告警窗口，按 `trace_id` 跳转到 Tempo 核对慢请求与错误。缺少链路时用实例和相邻时间的日志定位。禁止向工单粘贴明文消息、凭据或租户数据。

```logql
{service_name=~"scheduler"} | level=~"WARN|ERROR"
```

## 恢复

先修复依赖或撤销引发异常的配置，检查新旧版本协议和存储兼容性。需要回滚时逐个实例恢复上一兼容镜像，观察就绪和错误率后再继续。生产数据库迁移只前滚。

保留故障窗口及恢复后至少一个完整告警窗口的数据。确认目标仍被抓取、业务流量已恢复、相关计数没有新增或时延已回落，再关闭事件。SLO 的长窗口可能晚于业务恢复。

## 投递恢复顺序

1. 先看登记与取消的 RPC 结果，再看逐条结果。一个批量调用可含 500 条，RPC 成功仍可能有配额拒绝或版本过旧。
2. 用 `scheduler.dispatch` 追踪和持有者日志确认投递是否取得 PubAck。发布成功且消费滞后时由 processor 或 command 恢复对应 durable。
3. 分片重新竞争后观察投递滞后与重复投递。核对取消或覆盖时产生的补投递 outbox，禁止手工删除定时器或跳过租约。

## 告警索引

| 告警 | 级别 | 现象 |
|---|---|---|
| [`IotSchedulerInternalAvailabilityBudgetBurn`](iot-scheduler-internal-availability-budget-burn.md) | critical / warning | 定时器登记和取消的可用性预算超标 |
| [`IotSchedulerInternalLatencyBudgetBurn`](iot-scheduler-internal-latency-budget-burn.md) | warning | 登记与取消超过 100 毫秒的比例持续超标 |
| [`IotSchedulerFireDelayHigh`](iot-scheduler-fire-delay-high.md) | warning | 定时器到期至发布确认的时延预算超标 |
| [`IotSchedulerDispatchStalled`](iot-scheduler-dispatch-stalled.md) | critical | 定时器投递水位落后超过 30 秒 |
| [`IotSchedulerShardUnowned`](iot-scheduler-shard-unowned.md) | critical | 有持有者的调度分片少于 16 个 |
| [`IotSchedulerInternalCallsDenied`](iot-scheduler-internal-calls-denied.md) | warning | 调度内部调用被拒绝 |
| [`IotSchedulerInternalCallsBurst`](iot-scheduler-internal-calls-burst.md) | info，安全 | 调度登记或取消条目数异常突增 |
| [`IotSchedulerSupersededHigh`](iot-scheduler-superseded-high.md) | warning | processor 大量离线登记因版本失效 |
| [`IotSchedulerPendingHigh`](iot-scheduler-pending-high.md) | warning | 待触发定时器总量超过 200 万 |
| [`IotSchedulerPurgeLagHigh`](iot-scheduler-purge-lag-high.md) | warning | 已结束定时器超过保留期一小时仍未清理 |
| [`IotSchedulerOutboxLagHigh`](iot-scheduler-outbox-lag-high.md) | warning | scheduler 的 outbox 最旧记录滞后超过 60 秒 |
| [`IotSchedulerOutboxQuarantined`](iot-scheduler-outbox-quarantined.md) | warning | scheduler 的 outbox 存在隔离记录 |

[服务设计](../../../design/scheduler.md) · [SLO](../../../../deploy/observability/slo/scheduler.yaml) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml)

## P3 交接与告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [scheduler.rules.yaml](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml)。预算按 [Sloth 规格](../../../../deploy/observability/slo/scheduler.yaml) 分别结算。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotSchedulerCronStalled](iot-scheduler-cron-stalled.md) | critical | 平台值班 | 周期计划的决定或发布停滞 |
| [IotSchedulerCronBlocked](iot-scheduler-cron-blocked.md) | critical | 平台值班 | 存在不能继续求值的周期定义 |
| [IotSchedulerCronTruncated](iot-scheduler-cron-truncated.md) | warning | 平台值班 | 周期对账查询超过可读历史 |
| [IotSchedulerCronInspectionFailed](iot-scheduler-cron-inspection-failed.md) | warning | 平台值班 | 周期巡检未完成 |
| [IotSchedulerCronOrphan](iot-scheduler-cron-orphan.md) | critical | 平台值班 | 周期巡检发现孤儿或配额不一致 |
| [IotSchedulerCronPartitionLow](iot-scheduler-cron-partition-low.md) | warning | 平台值班 | 周期发生记录的未来分区不足 |
| [IotSchedulerClockSkew](iot-scheduler-clock-skew.md) | critical | 平台值班 | 调度副本时钟偏差超过分片保护线 |
| [IotSchedulerCronLatencyBudgetBurn](iot-scheduler-cron-latency-budget-burn.md) | critical / warning | 平台值班 | 周期管理接口在 500 毫秒内响应的错误预算消耗过快 |
| [IotSchedulerCronFireDelayHigh](iot-scheduler-cron-fire-delay-high.md) | critical / warning | 平台值班 | 周期到期在 1 秒内取得发布确认的错误预算消耗过快 |
