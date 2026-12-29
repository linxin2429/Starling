# 时序数据 data 值班入口

## 定位

打开 Grafana `iot-data`，按告警的环境和集群选择数据源。对照发布与配置变更时间，先看抓取状态，再区分业务降级、依赖不可用和资源饱和。

```promql
up{service=~"data-(writer|api)"}
```

本地 compose 默认管理端口如下。线上在获授权的管理网络检查对应实例的 `/healthz`、`/readyz` 和 `/metrics`。

```bash
curl --fail --silent --show-error http://127.0.0.1:19114/readyz
curl --fail --silent --show-error http://127.0.0.1:19115/readyz
```

分别核对 data-api 与 data-writer。查询经专用读适配器，写入、DDL 和 outbox 由 data-writer 承担。检查读写目标、凭据与网络策略，确认两个单元没有交叉使用账号。

在 Loki 选取告警窗口，按 `trace_id` 跳转到 Tempo 核对慢请求与错误。缺少链路时用实例和相邻时间的日志定位。禁止向工单粘贴明文消息、凭据或租户数据。

```logql
{service_name=~"data(-writer|-api)?"} | level=~"WARN|ERROR"
```

## 恢复

先修复依赖或撤销引发异常的配置，检查新旧版本协议和存储兼容性。需要回滚时逐个实例恢复上一兼容镜像，观察就绪和错误率后再继续。生产数据库迁移只前滚。

保留故障窗口及恢复后至少一个完整告警窗口的数据。确认目标仍被抓取、业务流量已恢复、相关计数没有新增或时延已回落，再关闭事件。SLO 的长窗口可能晚于业务恢复。

## 恢复前核对

1. 先查 [TDengine dnode](../infra/iot-infra-tdengine-dnode-down.md) 和 [磁盘](../infra/iot-infra-tdengine-disk-high.md)、熔断与分区缓冲。有效缓冲低于 30 分钟时按最短分区安排限流或扩容。恢复后补写的高时延样本可能暂时触发燃烧告警。
2. 仅 schema 管理器执行超级表与列的 DDL。读端出现写入或发现结构漂移时，按 [ADR-0046](../../../adr/0046-tdengine-reader-write-risk-acceptance.md) 处理并暂停读端上线。
3. 死信查看、重放和丢弃使用获授权的 API，保留申请和结果审计。先核对消费语义和重复执行风险，再小批重放可重放记录，禁止手工构造重放消息。

## 读端日志与安全告警

专用适配器单独开启 SQL 和 STMT 的 CSV 日志。Collector 只读挂载该实例日志到 `/var/log/tdengine-reader/`，按文件类型或 INSERT 首关键字分类，移除原文和文件名后写入 Loki。Collector 的 8889 端口在有事件时短暂暴露计数，Prometheus 每 15 秒抓取。生产部署必须同样隔离原始日志与采集检查点的访问权限、限制保留期，并验证首条记录可触发告警。

```logql
{service_name="tdengine-reader-adapter"} |= "tdengine reader write record"
```

日志不覆盖 WebSocket schemaless 写入。结构核对可以发现额外超级表、列、标签和字符串加宽，不能发现未改变结构的写入。禁止因没有日志或告警就认定读账号不能写。

在仓库根目录执行 [读端告警自检](../../../../deploy/observability/otel-collector/test-reader-alert.sh)。脚本依赖 Docker 和 Python 3，在临时隔离网络内新建测试实例，验证真实 SQL 和 STMT2 的首条告警及 Loki 脱敏。部署后仍需检查实际实例的日志挂载、权限和抓取状态。

## 告警索引

| 告警 | 级别 | 现象 |
|---|---|---|
| [`IotDataEventsBufferLow`](iot-data-events-buffer-low.md) | warning | EVENTS 最短分区缓冲低于 30 分钟 |
| [`IotDataQueryAvailabilityBudgetBurn`](iot-data-query-availability-budget-burn.md) | critical / warning | 北向数据接口可用性预算超标 |
| [`IotDataQueryLatencyHigh`](iot-data-query-latency-high.md) | critical / warning | 查询时延预算超标 |
| [`IotDataWriteLatencyBudgetBurn`](iot-data-write-latency-budget-burn.md) | critical / warning | 事件发布至时序落库的一秒预算超标 |
| [`IotDataWriterCircuitOpen`](iot-data-writer-circuit-open.md) | warning | TDengine 写入熔断超过五分钟未关闭 |
| [`IotDataWriterDependencyCircuitOpen`](iot-data-writer-dependency-circuit-open.md) | warning | 产品解析或结构补偿熔断持续打开 |
| [`IotDataWriterLagHigh`](iot-data-writer-lag-high.md) | warning | 时序消费者未全部暂停且积压超过十万 |
| [`IotDataWriterDlq`](iot-data-writer-dlq.md) | warning | data 消费者产生新死信 |
| [`IotDataTslDeadLetter`](iot-data-tsl-dead-letter.md) | critical | 物模型发布事件进入死信 |
| [`IotDataOutboxLagHigh`](iot-data-outbox-lag-high.md) | warning | data 的 outbox 最旧记录滞后超过 60 秒 |
| [`IotDataOutboxQuarantined`](iot-data-outbox-quarantined.md) | warning | data 的 outbox 存在隔离记录 |
| [`IotDataSchemaRequestStuck`](iot-data-schema-request-stuck.md) | critical | 时序熔断关闭但结构请求等待超过一分钟 |
| [`IotDataSchemaConflict`](iot-data-schema-conflict.md) | warning | 时序结构请求出现不可自动修复的失败 |
| [`IotDataRouteUnknownTenant`](iot-data-route-unknown-tenant.md) | critical | 对账后仍出现无档位路由的租户 |
| [`IotDataWriteErrors`](iot-data-write-errors.md) | critical | TDengine 批次或行写入错误率超过 1% |
| [`IotDataWriteLatencyHigh`](iot-data-write-latency-high.md) | warning | TDengine 单批写入 P99 超过一秒 |
| [`IotDataLatestCircuitOpen`](iot-data-latest-circuit-open.md) | critical | 最新值写入的 Valkey 熔断打开 |
| [`IotDataDlqReplayed`](iot-data-dlq-replayed.md) | info，安全 | data 执行了死信重放 |
| [`IotDataReplayUnaccounted`](iot-data-replay-unaccounted.md) | critical，安全 | 消费者收到无法由发布计数解释的重放消息 |
| [`IotDataReaderAdapterWrite`](iot-data-reader-adapter-write.md) | critical，安全 | 专用只读适配器出现写入尝试 |
| [`IotDataSchemaDrift`](iot-data-schema-drift.md) | critical，安全 | 发现平台未创建的时序结构 |
| [`IotDataSchemaCheckStale`](iot-data-schema-check-stale.md) | warning | 时序结构核对长期未完成或监控缺失 |

[服务设计](../../../design/data.md) · [SLO](../../../../deploy/observability/slo/data.yaml) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)

## P3 交接与告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [data.rules.yaml](../../../../deploy/observability/prometheus/rules/data.rules.yaml)。预算按 [Sloth 规格](../../../../deploy/observability/slo/data.yaml) 分别结算。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotDataRuleExecGap](iot-data-rule-exec-gap.md) | critical | 平台值班 | 执行记录过期或出现不可恢复缺口 |
| [IotDataCheckpointStalled](iot-data-checkpoint-stalled.md) | critical / warning | 平台值班 | 可用时序检查点推进缓慢或时序检查点不可证明或超过 5 分钟 |
| [IotDataStatusPrefixAtRisk](iot-data-status-prefix-at-risk.md) | warning | 平台值班 | 状态基线临近保留边界 |
| [IotDataMirrorCoverageLost](iot-data-mirror-coverage-lost.md) | critical | 平台值班 | 镜像出现新的时序覆盖缺口 |
| [IotDataArchiveMismatch](iot-data-archive-mismatch.md) | critical | 平台值班 | 权威执行记录与原始摘要冲突 |
| [IotDataRollupLate](iot-data-rollup-late.md) | warning | 平台值班 | 近期汇总窗口持续逾期或汇总巡检未提供近期统计 |
| [IotDataBatchIntegrityFailure](iot-data-batch-integrity-failure.md) | critical | 平台值班 | 汇总批次未通过完整性检查 |
| [IotDataLogWriteFailed](iot-data-log-write-failed.md) | warning | 平台值班 | 设备日志、归档或请求处理失败 |
| [IotDataExportFailureHigh](iot-data-export-failure-high.md) | warning | 平台值班 | 分析导出的依赖故障率持续偏高 |
| [IotDataGrantCheckUnavailable](iot-data-grant-check-unavailable.md) | warning | 平台值班 | 分析数据的主库授权复核持续失败 |
| [IotDataOrphanFound](iot-data-orphan-found.md) | warning | 平台值班 | 分析巡检发现孤儿引用或分析巡检超过每日完成时限 |
| [IotDataAnalyticsLatencyHigh](iot-data-analytics-latency-high.md) | critical / warning | 平台值班 | 分析查询时延预算消耗过快 |
| [IotDataRuleExecLagHigh](iot-data-rule-exec-lag-high.md) | critical / warning | 平台值班 | 执行记录在原始时刻后 5 秒内确认写入的错误预算消耗过快 |
| [IotDataRollupLatencyBudgetBurn](iot-data-rollup-latency-budget-burn.md) | critical / warning | 平台值班 | 小时或日汇总发布预算消耗过快 |
