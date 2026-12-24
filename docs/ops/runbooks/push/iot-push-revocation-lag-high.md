# Runbook：IotPushRevocationLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushRevocationLagHigh` |
| 所属服务 | `push` |
| 严重级别 | warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushRevocationLagHigh
  expr: |
    histogram_quantile(0.99, sum by (le, instance) (rate(iot_push_revocation_lag_seconds_bucket[5m]))) > 5
  for: 10m
  labels:
    severity: warning
    service: push
  annotations:
    summary: "吊销与停用生效的 P99 超过 5 秒"
    description: "{{ $labels.instance }} 的吊销处理延迟 P99 为 {{ $value | humanizeDuration }}，已连续 10 分钟超过 5 秒。"
    runbook_url: "docs/ops/runbooks/push/iot-push-revocation-lag-high.md"
```

## 2. 含义

吊销与停用生效的 P99 超过 5 秒。

## 3. 影响

已撤销令牌对应的推送可能继续，角色变化也可能延迟要求重新认证。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
histogram_quantile(0.99, sum by (le, instance) (rate(iot_push_revocation_lag_seconds_bucket[5m])))
```

```promql
iot_mq_outbox_lag_seconds{svc="iam"}
```

```promql
sum by (instance, event) (increase(iot_mq_connection_events_total{service="push"}[5m]))
```

对照 iam 的发生时间、outbox 滞后、NATS 重连和 push 处理完匹配会话的时间，先校对节点时钟。

## 6. 处置

恢复 iam 优先发布和 NATS 订阅。若广播发生重置，按 [吊销遗漏手册](iot-push-revocation-missed.md) 处置。

恢复后抽查新吊销通知覆盖所有副本，P99 回到 5 秒内。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
