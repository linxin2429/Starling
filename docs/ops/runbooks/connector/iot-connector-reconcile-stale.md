# Runbook：IotConnectorReconcileStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorReconcileStale` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorReconcileStale
  expr: |
    iot_connector_reconcile_age_seconds > 90
  for: 1m
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "会话对账超过 90 秒未完整成功"
    description: "{{ $labels.instance }} 连续 1 分钟未恢复，最近成功距今 {{ $value | humanizeDuration }}。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-reconcile-stale.md"
```

## 2. 含义

会话对账超过 90 秒未完整成功。

## 3. 影响

会话索引或注册表丢失后可能未及时修复，失效会话存在下行错误风险。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_connector_reconcile_age_seconds
```

```promql
sum by (result) (increase(iot_connector_reconcile_sessions_total[10m]))
```

```promql
histogram_quantile(0.99, sum by (le, result) (rate(iot_connector_reconcile_duration_seconds_bucket[5m])))
```

检查完整、部分成功与跳过轮次，核对 Valkey 读取超时、租约和会话集合规模。查 restored 与 superseded 的变化。

## 6. 处置

恢复对应分片的读取能力，保持有效租约。等待全量对账完成，不强制写回已被新连接接管的记录。

恢复后确认完整轮次成功，并抽样核对下行路由到最新会话。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
