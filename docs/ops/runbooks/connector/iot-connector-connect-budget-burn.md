# Runbook：IotConnectorConnectBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorConnectBudgetBurn` |
| 所属服务 | `connector` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | connect-availability（99.9%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorConnectBudgetBurn
  expr: |
    (service:connector_connect_availability:ratio_rate1h > (14.4 * 0.001)
      and service:connector_connect_availability:ratio_rate5m > (14.4 * 0.001))
    or
    (service:connector_connect_availability:ratio_rate6h > (6 * 0.001)
      and service:connector_connect_availability:ratio_rate30m > (6 * 0.001))
  labels:
    severity: critical
    service: connector
  annotations:
    summary: "设备连接可用性预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-connect-budget-burn.md"

- alert: IotConnectorConnectBudgetBurn
  expr: |
    (service:connector_connect_availability:ratio_rate1d > (3 * 0.001)
      and service:connector_connect_availability:ratio_rate2h > (3 * 0.001))
    or
    (service:connector_connect_availability:ratio_rate3d > (1 * 0.001)
      and service:connector_connect_availability:ratio_rate6h > (1 * 0.001))
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "设备连接可用性预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-connect-budget-burn.md"
```

## 2. 含义

设备连接可用性预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

设备新连接与断线重连可能失败。认证拒绝和协议错误不计作平台故障。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance, result) (rate(iot_connector_connects_total[5m]))
```

```promql
iot_connector_lease_age_seconds
```

```promql
iot_connector_conn_events_pending
```

```promql
iot_connector_connections / (iot_connector_connection_limit > 0)
```

按拒绝结果定位依赖故障、注册表、上行准入或过载，再查 mqtt.connect 中的认证与 claim 时延。

## 6. 处置

先恢复异常依赖。容量不足时增加可用接入节点，引导客户端退避重连，保持现有会话的租约和吊销校验。

恢复后确认正常认证可获得 CONNACK，四类平台拒绝速率下降。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
