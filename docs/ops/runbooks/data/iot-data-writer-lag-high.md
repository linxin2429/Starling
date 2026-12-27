# Runbook：IotDataWriterLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataWriterLagHigh` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataWriterLagHigh
  expr: |
    sum by (consumer) (max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="data-writer-tdengine"})) > 100000
      and on () min(iot_mq_consumer_paused{consumer="data-writer-tdengine"}) == 0
  for: 5m
  labels:
    severity: warning
    service: data
  annotations:
    summary: "时序消费者未全部暂停且积压超过十万"
    description: "跨分区待拉取 {{ $value | humanize }} 条，已持续 5 分钟。"
    runbook_url: "docs/ops/runbooks/data/iot-data-writer-lag-high.md"
```

## 2. 含义

时序消费者未全部暂停且积压超过十万。

## 3. 影响

事件进入历史查询的时间推迟，长期积压会降低 EVENTS 可用缓冲。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
max by (stream) (iot_mq_consumer_pending_messages{consumer="data-writer-tdengine"})
```

```promql
iot_mq_consumer_paused{consumer="data-writer-tdengine"}
```

```promql
histogram_quantile(0.99, sum by (le, consumer) (rate(iot_data_writer_batch_duration_seconds_bucket[5m])))
```

```promql
iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+"}
```

按分区取副本报告的最大 pending，再汇总。区分热点分区、写批延迟、重试和 schema 补偿。全部暂停时由熔断告警追踪。

## 6. 处置

在存储可承载时加快消费或增加副本，先排除单分区或 DDL 阻塞。按最低缓冲时长评估限流。

恢复后确认积压趋势持续下降且各分区均在前进。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
