# Runbook：IotConnectorCrlStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorCrlStale` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorCrlStale
  expr: |
    iot_connector_crl_age_seconds > 900
  for: 1m
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "在用签发者的 CRL 超过十五分钟未刷新"
    description: "{{ $labels.instance }} 最旧 CRL 年龄 {{ $value | humanizeDuration }}，持续 1 分钟。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-crl-stale.md"
```

## 2. 含义

在用签发者的 CRL 超过十五分钟未刷新。

## 3. 影响

X.509 新连接需逐次查询 pki，验签依赖压力增加，已有会话复核可能推迟。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_connector_crl_age_seconds
```

```promql
sum by (kind, result) (increase(iot_connector_rechecks_total[10m]))
```

```promql
iot_connector_crl_regressed_issuers
```

检查在用签发者、pki 可达性、签名能力和 CRL 拉取错误。没有在用签发者时该年龄序列缺失属正常。区分编号倒退。

## 6. 处置

恢复 pki 出具和传输。观察逐个查询绑定的拒绝及复核速率，保持吊销校验。编号倒退时先执行[对应手册](iot-connector-crl-regressed.md)。

恢复后确认全部在用签发者 CRL 刷新且已吊销证书被拒绝。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
