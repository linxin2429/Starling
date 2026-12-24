# Runbook：IotConnectorUplinkInvalid

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorUplinkInvalid` |
| 所属服务 | `connector` |
| 严重级别 | critical |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorUplinkInvalid
  expr: |
    sum by (instance, qos) (increase(iot_connector_uplink_results_total{result="invalid"}[10m])) > 0
  labels:
    severity: critical
    service: connector
  annotations:
    summary: "connector 构造的上行信封不合规"
    description: "{{ $labels.instance }} 的 QoS {{ $labels.qos }} 在 10 分钟内出现 {{ $value | humanize }} 次 invalid。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-uplink-invalid.md"
```

## 2. 含义

connector 构造的上行信封不合规。

## 3. 影响

受影响消息无法提交，QoS 0 数据可能丢失。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance, qos, result) (rate(iot_connector_uplink_results_total[5m]))
```

```promql
sum(increase(iot_connector_trace_publish_failures_total[10m]))
```

按实例、协议、QoS 和发布版本定位，抽查脱敏追踪中的校验原因。区分 connector 信封构造错误与设备报文 malformed。

## 6. 处置

隔离异常版本，核对 topic、事件头、mid 和服务端时间字段。修复构造逻辑后先在受控设备验证，勿绕过信封校验。

恢复后确认所有 QoS 恢复合法提交，invalid 无新增。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
