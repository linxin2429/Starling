# Runbook：IotProcessorConsumerLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorConsumerLagHigh` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorConsumerLagHigh
  expr: |
    max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="processor-uplink"}) > 100000
  for: 10m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "单个上行分区待拉取消息超过 10 万"
    description: "{{ $labels.stream }} 积压 {{ $value | humanize }} 条，已持续 10 分钟。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-consumer-lag-high.md"
```

## 2. 含义

单个上行分区待拉取消息超过 10 万。

## 3. 影响

受影响分区的消息至少积压约 80 秒的估算稳态流量，设备处理时延增加。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="processor-uplink"})
```

```promql
histogram_quantile(0.99, sum by (le, stage) (rate(iot_processor_batch_stage_duration_seconds_bucket[5m])))
```

```promql
iot_mq_stream_buffer_seconds{stream=~"UPLINK_[0-9]+"}
```

同一 durable 在多个副本重复报告，按每个流最大值定位热点。先查暂停与熔断，再比较热点分区阶段耗时和消费者吞吐。

## 6. 处置

恢复依赖，按积压分区增加消费能力或限制异常来源。保持 durable 及原始消息，禁止清空消费者进度。

恢复后核查最坏分区积压持续下降、缓冲时长和处理时延恢复。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
