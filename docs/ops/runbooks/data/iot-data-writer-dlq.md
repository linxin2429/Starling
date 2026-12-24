# Runbook：IotDataWriterDlq

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataWriterDlq` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataWriterDlq
  expr: |
    sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{svc="data"}[5m])) > 0
  labels:
    severity: warning
    service: data
  annotations:
    summary: "data 消费者产生新死信"
    description: "{{ $labels.consumer }} 因 {{ $labels.reason }} 在 5 分钟内新增 {{ $value | humanize }} 条死信。"
    runbook_url: "docs/ops/runbooks/data/iot-data-writer-dlq.md"
```

## 2. 含义

data 消费者产生新死信。

## 3. 影响

部分历史数据、最新值、日志或补偿任务可能缺失。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{svc="data"}[5m]))
```

```promql
sum by (consumer, result) (rate(iot_data_writer_messages_total[5m]))
```

```promql
sum by (source, result) (increase(iot_data_schema_requests_total[10m]))
```

按 durable 和失败原因定位，检查载荷校验、路由、结构版本及重试耗尽。若为 data-dom-tsl，同时按对应 critical 手册处理。

## 6. 处置

修复故障后核对原始消息、幂等键、保留期和可重放判定。小批重放后抽查目标库，禁止批量丢弃。

恢复后核查消费端恢复及目标数据可见，无新死信。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
