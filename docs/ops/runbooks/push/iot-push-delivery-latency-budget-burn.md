# Runbook：IotPushDeliveryLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushDeliveryLatencyBudgetBurn` |
| 所属服务 | `push` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | delivery-latency（99%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushDeliveryLatencyBudgetBurn
  expr: |
    (service:push_delivery_latency:ratio_rate1h > (14.4 * 0.01)
      and service:push_delivery_latency:ratio_rate5m > (14.4 * 0.01))
    or
    (service:push_delivery_latency:ratio_rate6h > (6 * 0.01)
      and service:push_delivery_latency:ratio_rate30m > (6 * 0.01))
  labels:
    severity: critical
    service: push
  annotations:
    summary: "更新帧投递的 200 毫秒时延预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/push/iot-push-delivery-latency-budget-burn.md"

- alert: IotPushDeliveryLatencyBudgetBurn
  expr: |
    (service:push_delivery_latency:ratio_rate1d > (3 * 0.01)
      and service:push_delivery_latency:ratio_rate2h > (3 * 0.01))
    or
    (service:push_delivery_latency:ratio_rate3d > (1 * 0.01)
      and service:push_delivery_latency:ratio_rate6h > (1 * 0.01))
  labels:
    severity: warning
    service: push
  annotations:
    summary: "更新帧投递的 200 毫秒时延预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/push/iot-push-delivery-latency-budget-burn.md"
```

## 2. 含义

更新帧投递的 200 毫秒时延预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

成功写出的更新在服务内排队或网络写入耗时过长，用户看到的实时状态滞后。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
histogram_quantile(0.99, sum by (le, type) (rate(iot_push_delivery_duration_seconds_bucket[5m])))
```

```promql
iot_push_queued_bytes
```

```promql
sum by (instance) (increase(iot_push_closes_total{reason="slow_consumer"}[10m]))
```

```promql
histogram_quantile(0.99, sum by (le, type) (rate(iot_push_event_age_seconds_bucket[5m])))
```

比较事件年龄和服务内时延。年龄单独升高时查上游，投递变慢时按实例比较排队内存、CPU 和慢连接关闭量。SSE 连接存续时长不参与该 SLI。

## 6. 处置

限制异常发布来源并扩充有压力的副本。处理客户端消费不足，保持发送队列和写入时限，出现 DataLoss 时引导客户端补读。

恢复后核对队列回落、更新帧时延恢复且慢连接比例稳定。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
