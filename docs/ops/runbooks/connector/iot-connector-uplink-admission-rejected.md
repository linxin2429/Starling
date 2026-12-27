# Runbook：IotConnectorUplinkAdmissionRejected

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorUplinkAdmissionRejected` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorUplinkAdmissionRejected
  expr: |
    sum by (instance) (increase(iot_connector_connects_total{result="uplink_unavailable"}[5m])) > 0
    or max by (instance) (
      min_over_time(iot_connector_uplink_partition_stalled[1m]) > 0
      and iot_connector_uplink_partition_stalled offset 1m > 0
      and iot_connector_uplink_partition_stalled > 0
    )
    or max by (instance) (
      min_over_time(iot_connector_conn_events_pending[2m]) > 4000
      and iot_connector_conn_events_pending offset 2m > 4000
      and iot_connector_conn_events_pending > 4000
    )
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "上行准入拒绝、分区停顿或连接事件积压"
    description: "{{ $labels.instance }} 上行受阻。当前值 {{ $value | humanize }} 依次取首个越界项，分别为近 5 分钟准入拒绝数、持续 1 分钟的分区停顿标志或近 2 分钟最小待发数。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-uplink-admission-rejected.md"
```

## 2. 含义

上行准入拒绝、分区停顿或连接事件积压。

## 3. 影响

连接事件无法及时发布，新设备可能被拒绝接入。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance, result) (rate(iot_connector_connects_total[5m]))
```

```promql
iot_connector_uplink_partition_stalled
```

```promql
iot_connector_conn_events_pending
```

```promql
histogram_quantile(0.99, sum by (le, instance) (rate(iot_connector_uplink_commit_duration_seconds_bucket[5m])))
```

先定位受影响实例和分区，核对 UPLINK 写满、JetStream 超时、拒绝发布和上游握手突发。比较待发队列与流消费速度。

## 6. 处置

恢复 NATS 发布与下游消费，暂缓集中重连或摘流。保留连接事件队列和准入限制，等待低水位自动恢复。

恢复后确认停顿分区恢复、待发队列回落，合法设备重新接入。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
