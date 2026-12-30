# Runbook：IotConnectorConnectionsNearLimit

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorConnectionsNearLimit` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorConnectionsNearLimit
  expr: |
    iot_connector_connections / (iot_connector_connection_limit > 0) > 0.85
  for: 10m
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "接入节点连接数超过配置上限的 85%"
    description: "{{ $labels.instance }} 占用 {{ $value | humanizePercentage }}，持续 10 分钟。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-connections-near-limit.md"
```

## 2. 含义

接入节点连接数超过配置上限的 85%。

## 3. 影响

剩余容量不足以承接故障节点重连，可能触发过载拒绝。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_connector_connections / (iot_connector_connection_limit > 0)
```

```promql
iot_connector_connection_limit
```

```promql
sum by (instance, result) (rate(iot_connector_connects_total[5m]))
```

核对 max_connections 实际配置、各节点分布、负载均衡和重连来源，评估失去一个节点时剩余容量。

结合看板核对进程 RSS、容器内存和保留字节。遗嘱接近 64 MiB 时带遗嘱的连接可能收到 `overloaded`。下行接近 192 MiB 且 `iot_connector_downlink_budget_rejections_total` 增长时，按实例排查大广播、慢读和未确认的 QoS1。预算未包括 TLS、内核缓冲与全部对象开销，连接水位低也可能有内存压力。

## 6. 处置

增加接入节点并平滑分流。按剩余节点数乘单节点上限的 85% 重新核算预算，避免一次摘流多个节点。

恢复后确认最高占用低于阈值，正常连接不被过载拒绝。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
