# Runbook：IotConnectorCrlRegressed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorCrlRegressed` |
| 所属服务 | `connector` |
| 严重级别 | critical |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorCrlRegressed
  expr: |
    iot_connector_crl_regressed_issuers > 0
  labels:
    severity: critical
    service: connector
  annotations:
    summary: "签发者 CRL 编号回退或吊销列表不完整"
    description: "{{ $labels.instance }} 有 {{ $value }} 个签发者处于倒退状态，禁止先重启 connector。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-crl-regressed.md"
```

## 2. 含义

签发者 CRL 编号回退或吊销列表不完整。

## 3. 影响

该签发者的 X.509 新连接全部被拒，已吊销证书的复核可能延迟。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_connector_crl_regressed_issuers
```

```promql
iot_connector_crl_age_seconds
```

```promql
sum by (kind, result) (increase(iot_connector_rechecks_total[10m]))
```

记录各节点已接受的最高编号和相关签发者。联系 pki 核对数据库恢复、签名及完整吊销清单，特别检查虽然编号变大但缺失历史序列号的情况。

## 6. 处置

先恢复 pki，保留节点内存中的最高编号，期间禁止重启或回滚 connector。重新出具编号严格大于已接受最高值、包含全部历史吊销序列号的完整 CRL，等待各节点正常校验。

恢复后逐节点确认倒退计数归零、已吊销证书仍被拒绝且合法证书可用。仅在 pki 修复且所有节点都已恢复后，才可按[值班入口](README.md)逐节点维护。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
