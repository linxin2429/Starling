# Runbook：IotDataRouteUnknownTenant

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataRouteUnknownTenant` |
| 所属服务 | `data` |
| 严重级别 | critical |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataRouteUnknownTenant
  expr: |
    sum(rate(iot_data_route_unknown_tenant_total[1m])) > 0
  for: 5m
  labels:
    severity: critical
    service: data
  annotations:
    summary: "对账后仍出现无档位路由的租户"
    description: "未知租户计数连续增长 5 分钟，近 1 分钟每秒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/data/iot-data-route-unknown-tenant.md"
```

## 2. 含义

对账后仍出现无档位路由的租户。

## 3. 影响

无法选择正确的档位库，相关租户的写入可能延迟或进入死信。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum(increase(iot_data_route_unknown_tenant_total[10m]))
```

```promql
sum by (trigger, result) (increase(iot_data_route_refreshes_total[10m]))
```

核对 iam 租户建立时间、档位映射、目标库和最近 PG 对账结果，排除非预期租户消息。

## 6. 处置

恢复授权的档位配置和路由对账，确保目标库已建。禁止用默认租户、其他租户或未授权档位代写。

恢复后确认未知计数停止，核查积压写回正确档位及时间范围。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
