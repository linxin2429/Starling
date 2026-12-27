# Runbook：IotPushCapacityNearLimit

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushCapacityNearLimit` |
| 所属服务 | `push` |
| 严重级别 | warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushCapacityNearLimit
  expr: |
    sum by (instance) (iot_push_connections) / (max by (instance) (iot_push_connection_limit) > 0) > 0.8
    or max by (instance) (iot_push_device_subscriptions) / (max by (instance) (iot_push_device_subscription_limit) > 0) > 0.8
  for: 10m
  labels:
    severity: warning
    service: push
  annotations:
    summary: "实时订阅单副本容量使用超过 80%"
    description: "{{ $labels.instance }} 的容量占用率为 {{ $value | humanizePercentage }}，已连续 10 分钟超过 80%。连接和设备订阅同时超标时优先报告连接。"
    runbook_url: "docs/ops/runbooks/push/iot-push-capacity-near-limit.md"
```

## 2. 含义

实时订阅单副本容量使用超过 80%。

## 3. 影响

达到副本上限后停止接收新连接，新订阅可能被拒绝。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance) (iot_push_connections) / (max by (instance) (iot_push_connection_limit) > 0)
```

```promql
max by (instance) (iot_push_device_subscriptions) / (max by (instance) (iot_push_device_subscription_limit) > 0)
```

```promql
iot_push_queued_bytes
```

按副本而非全局均值核对连接和设备订阅比例。检查异常客户端、长连接分布及单会话订阅规模，设备计数包含不可见目标。

## 6. 处置

预留新实例容量并逐步分流。限制异常来源，必要时引导分批重连，禁止只上调内存配额外的订阅上限。

恢复后检查所有实例恢复到安全水位且握手平台错误不再增加。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
