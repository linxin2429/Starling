# Runbook：IotConnectorWatermarkRegression

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorWatermarkRegression` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 安全值班与 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorWatermarkRegression
  expr: |
    sum(increase(iot_connector_revocation_watermark_regressions_total[10m])) > 0
  labels:
    severity: warning
    service: connector
    team: security
  annotations:
    summary: "设备吊销水位出现纠偏"
    description: "10 分钟内检测到 {{ $value | humanize }} 次水位回退纠偏。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-watermark-regression.md"
```

## 2. 含义

设备吊销水位出现纠偏。

## 3. 影响

异常高水位可能阻断合法设备，也可能掩盖一次真实吊销。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance) (increase(iot_connector_revocation_watermark_regressions_total[10m]))
```

```promql
sum by (kind, result) (increase(iot_connector_rechecks_total[10m]))
```

按同一 device_id 核对 device 权威 revision、事件来源和 claim 改写顺序。同名重建设备 revision 不具可比性，需分开核验。

## 6. 处置

隔离异常发布来源并通知安全值班，按设备权威状态重新核验凭据。禁止人工下调水位，必要时经授权改写代标记并观察全部副本复核。

恢复后确认旧凭据被拒、新凭据可正常认证，水位与权威版本一致。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
