# Runbook：IotConnectorRevocationDeadLetter

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorRevocationDeadLetter` |
| 所属服务 | `connector` |
| 严重级别 | critical |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorRevocationDeadLetter
  expr: |
    sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{consumer=~"connector-dom-(device|tenant)"}[5m])) > 0
  labels:
    severity: critical
    service: connector
  annotations:
    summary: "设备吊销或租户停用事件进入死信"
    description: "{{ $labels.consumer }} 因 {{ $labels.reason }} 在 5 分钟内新增 {{ $value | humanize }} 条死信。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-revocation-dead-letter.md"
```

## 2. 含义

设备吊销或租户停用事件进入死信。

## 3. 影响

凭据重置、设备禁用或租户停用可能未及时断开存量会话，旧上下文仍可能被使用。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{consumer=~"connector-dom-(device|tenant)"}[5m]))
```

```promql
sum by (kind, result) (increase(iot_connector_rechecks_total[10m]))
```

```promql
sum by (result) (increase(iot_connector_tenant_state_events_total[10m]))
```

立即核对对应事件的权威状态、消费失败原因及 Valkey WAITAOF。检查设备代标记改写或租户全量对账是否已成功，进程在后台重试完成前退出可能丢失重建标记。

## 6. 处置

先恢复持久化与消费，立即按授权重放适用的死信。设备事件无法重放时，由值班操作员用同一集群的 connector 配置执行 `connector reset-generations` 并核对各主节点持久化。租户事件触发全量对账，版本冲突按[状态重建手册](iot-connector-tenant-state-version-jump.md)处理。

恢复后确认旧凭据无法上线、目标会话已断开，租户停用状态和 iam 一致，重放留有审计。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
