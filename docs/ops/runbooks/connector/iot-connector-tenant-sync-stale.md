# Runbook：IotConnectorTenantSyncStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorTenantSyncStale` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorTenantSyncStale
  expr: |
    iot_connector_tenant_sync_age_seconds > 900
  for: 1m
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "租户状态超过十五分钟未完成全量同步"
    description: "{{ $labels.instance }} 全量对账滞后 {{ $value | humanizeDuration }}，持续 1 分钟。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-tenant-sync-stale.md"
```

## 2. 含义

租户状态超过十五分钟未完成全量同步。

## 3. 影响

租户停用事件丢失时缺少周期兜底，未及时停用的连接可能继续接入。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_connector_tenant_sync_age_seconds
```

```promql
sum by (result) (increase(iot_connector_tenant_state_events_total[10m]))
```

```promql
sum by (consumer) (max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="connector-dom-tenant"}))
```

核对 iam 租户分页读取、Valkey 状态合并与 WAITAOF 结果。检查 _synced 更新时间以及租户停用消费端是否同时异常。

## 6. 处置

恢复 iam 全量对账和持久化路径。涉及停用租户时由安全值班确认状态并按授权断开存量会话，不手工伪造 _synced。

恢复后确认全量成功时间更新，受影响租户不能再次上线。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
