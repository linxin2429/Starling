# Runbook：IotCommandConsumerLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandConsumerLagHigh` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandConsumerLagHigh
  expr: |
    sum by (consumer) (max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer=~"command-(reply|delivery|status|timer)"})) > 10000
  for: 5m
  labels:
    severity: warning
    service: command
  annotations:
    summary: "指令消费者积压超过一万条"
    description: "{{ $labels.consumer }} 在各分区共积压 {{ $value | humanize }} 条，已持续 5 分钟。"
    runbook_url: "docs/ops/runbooks/command/iot-command-consumer-lag-high.md"
```

## 2. 含义

指令消费者积压超过一万条。

## 3. 影响

回复、写出结果、上线补发或定时处理滞后。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
max by (consumer, stream) (iot_mq_consumer_pending_messages{consumer=~"command-(reply|delivery|status|timer)"})
```

```promql
sum by (consumer, result) (rate(iot_mq_messages_handled_total{consumer=~"command-(reply|delivery|status|timer)"}[5m]))
```

按 durable 判断路径。reply 和 delivery 查 PG 更新，status 查 Valkey 与登记补偿，timer 查租约冲突和重复投递。

## 6. 处置

恢复依赖后在数据库容量允许时增加消费者。保留原 durable，避免重置进度或提前确认。

恢复后确认四个消费者恢复确认，最慢分区的存量回落。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
