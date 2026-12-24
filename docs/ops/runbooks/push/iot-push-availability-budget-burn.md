# Runbook：IotPushAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushAvailabilityBudgetBurn` |
| 所属服务 | `push` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | handshake-availability（99.9%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushAvailabilityBudgetBurn
  expr: |
    (service:push_handshake_availability:ratio_rate1h > (14.4 * 0.001)
      and service:push_handshake_availability:ratio_rate5m > (14.4 * 0.001))
    or
    (service:push_handshake_availability:ratio_rate6h > (6 * 0.001)
      and service:push_handshake_availability:ratio_rate30m > (6 * 0.001))
  labels:
    severity: critical
    service: push
  annotations:
    summary: "实时订阅握手可用性预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/push/iot-push-availability-budget-burn.md"

- alert: IotPushAvailabilityBudgetBurn
  expr: |
    (service:push_handshake_availability:ratio_rate1d > (3 * 0.001)
      and service:push_handshake_availability:ratio_rate2h > (3 * 0.001))
    or
    (service:push_handshake_availability:ratio_rate3d > (1 * 0.001)
      and service:push_handshake_availability:ratio_rate6h > (1 * 0.001))
  labels:
    severity: warning
    service: push
  annotations:
    summary: "实时订阅握手可用性预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/push/iot-push-availability-budget-burn.md"
```

## 2. 含义

实时订阅握手可用性预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

WebSocket 或 SSE 客户端可能不能完成首次认证。已有连接是否受影响要另看会话状态。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (transport, result) (rate(iot_push_handshakes_total[5m]))
```

```promql
sum by (trigger, result) (rate(iot_push_visibility_resolves_total[5m]))
```

```promql
sum by (instance, event) (increase(iot_mq_connection_events_total{service="push"}[5m]))
```

```promql
sum by (instance) (iot_push_connections) / (max by (instance) (iot_push_connection_limit) > 0)
```

区分 unavailable 与 internal，比较两种传输。核对身份认证、device 可见性解析、NATS 连接和各副本容量。首次认证被拒的业务结果不计为平台错误。

## 6. 处置

恢复 iam、device 或 NATS。容量不足时扩容并逐步引入新连接，避免同时驱逐在线会话。

恢复后确认两种传输都可认证，实际更新能够抵达客户端。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
