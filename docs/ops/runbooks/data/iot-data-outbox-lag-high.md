# Runbook：IotDataOutboxLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataOutboxLagHigh` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataOutboxLagHigh
  expr: |
    max(iot_mq_outbox_lag_seconds{svc="data"}) > 60
  for: 5m
  labels:
    severity: warning
    service: data
  annotations:
    summary: "data 的 outbox 最旧记录滞后超过 60 秒"
    description: "该状态持续 5 分钟，最旧记录滞后 {{ $value | humanizeDuration }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-outbox-lag-high.md"
```

## 2. 含义

data 的 outbox 最旧记录滞后超过 60 秒。

## 3. 影响

审计或任务步骤可能停止发布。批量重放一小时没有推进会失败，过期步骤放回后不再执行，需核对原任务并按剩余范围重新创建。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_mq_outbox_pending_records{svc="data"}
```

```promql
sum by (stream, kind) (rate(iot_mq_publish_errors_total{service=~"data-(writer|api)"}[5m]))
```

比较 leader 和副本的积压，检查 data-writer 到 audit.data.> 与 task.data.> 的通道 是否拒绝发布，再按错误分类确认鉴权失败、网络超时或容量耗尽。所有发布都停顿时核查 outbox 租约与平台数据库账号。

## 6. 处置

恢复数据库与 NATS 的连接和发布权限。流已满时先恢复消费并评估扩容，保持 relay 自动重试，禁止删表或清空流。

恢复后确认待发布数和最旧记录滞后回到基线，抽查积压消息已到达目标流。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
