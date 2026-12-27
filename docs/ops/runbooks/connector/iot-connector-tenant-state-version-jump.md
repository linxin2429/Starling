# Runbook：IotConnectorTenantStateVersionJump

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorTenantStateVersionJump` |
| 所属服务 | `connector` |
| 严重级别 | critical |
| 负责人 | 数据面 connector |
| 值班组 | 安全值班与 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorTenantStateVersionJump
  expr: |
    sum(increase(iot_connector_tenant_state_events_total{result="rejected_jump"}[10m])) > 0
  labels:
    severity: critical
    service: connector
    team: security
  annotations:
    summary: "租户状态版本跳变超过上限"
    description: "10 分钟内拒绝 {{ $value | humanize }} 次异常版本，需核对 iam 权威状态。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-tenant-state-version-jump.md"
```

## 2. 含义

租户状态版本跳变超过上限。

## 3. 影响

可能存在伪造事件。上限以内的错误高版本也可能持续覆盖真实停用状态。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (result) (increase(iot_connector_tenant_state_events_total[10m]))
```

```promql
iot_connector_tenant_sync_age_seconds
```

暂停可疑发布来源，保留原事件和审计。以受控只读账号分页 HSCAN `iot:node:tenants`，逐租户比对 iam 权威版本、状态与 _synced，先等待已触发的全量对账。

## 6. 处置

确认不一致仍存在且 iam 可用时，按应急授权备份该键用于取证，仅删除 `iot:node:tenants`。下一次受控上线触发全量对账。重建期间新连接可能被拒绝，禁止手工填充 _synced 或恢复可疑快照。

恢复后再次逐租户核对版本、状态和同步时间，验证真实停用可以拒绝上线并断开存量会话。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
