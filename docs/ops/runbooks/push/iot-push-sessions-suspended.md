# Runbook：IotPushSessionsSuspended

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushSessionsSuspended` |
| 所属服务 | `push` |
| 严重级别 | warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushSessionsSuspended
  expr: |
    sum(iot_push_sessions{state="suspended"}) > 20
      and sum(iot_push_sessions{state="suspended"}) / (sum(iot_push_sessions) > 0) > 0.1
  for: 5m
  labels:
    severity: warning
    service: push
  annotations:
    summary: "暂停推送的会话超过 20 个且占比超过 10%"
    description: "已持续 5 分钟，当前 {{ $value | humanize }} 个会话暂停。"
    runbook_url: "docs/ops/runbooks/push/iot-push-sessions-suspended.md"
```

## 2. 含义

暂停推送的会话超过 20 个且占比超过 10%。

## 3. 影响

连接可能仍在，但权限与目标范围未确认前无法推送更新。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance, state) (iot_push_sessions)
```

```promql
sum by (trigger, result) (rate(iot_push_visibility_resolves_total[5m]))
```

```promql
sum by (instance, event) (increase(iot_mq_connection_events_total{service="push"}[5m]))
```

按实例核对 NATS 重连、iam 授权版本和 device 可见性重算结果，区分限速、依赖不可用与重新认证。

## 6. 处置

恢复依赖并等待权限重查及目标解析。避免绕过授权检查强制恢复，必要时通过受控重连分流。

恢复后检查 active 占比回升，暂停期间遗漏由客户端补读。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
