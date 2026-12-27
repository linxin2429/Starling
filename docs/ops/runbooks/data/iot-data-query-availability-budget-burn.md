# Runbook：IotDataQueryAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataQueryAvailabilityBudgetBurn` |
| 所属服务 | `data` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | query-availability（99.9%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataQueryAvailabilityBudgetBurn
  expr: |
    (service:data_query_availability:ratio_rate1h > (14.4 * 0.001)
      and service:data_query_availability:ratio_rate5m > (14.4 * 0.001))
    or
    (service:data_query_availability:ratio_rate6h > (6 * 0.001)
      and service:data_query_availability:ratio_rate30m > (6 * 0.001))
  labels:
    severity: critical
    service: data
  annotations:
    summary: "北向数据接口可用性预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-query-availability-budget-burn.md"

- alert: IotDataQueryAvailabilityBudgetBurn
  expr: |
    (service:data_query_availability:ratio_rate1d > (3 * 0.001)
      and service:data_query_availability:ratio_rate2h > (3 * 0.001))
    or
    (service:data_query_availability:ratio_rate3d > (1 * 0.001)
      and service:data_query_availability:ratio_rate6h > (1 * 0.001))
  labels:
    severity: warning
    service: data
  annotations:
    summary: "北向数据接口可用性预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-query-availability-budget-burn.md"
```

## 2. 含义

北向数据接口可用性预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

最新值、时序查询、日志和死信操作可能因平台错误失败。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service=~"iot[.]data[.]v1[.].+"}[5m]))
```

```promql
sum by (query, result) (rate(iot_data_queries_total[5m]))
```

```promql
iot_data_query_circuit_open
```

按方法和状态码定位故障，核对读适配器、device 可见性解析、PG 与 Valkey。区分权限拒绝、客户端参数问题和服务端超时。

## 6. 处置

恢复对应依赖。查询过载时优先限制大范围查询，维持设备可见性检查。禁止切换到写适配器绕过故障。

恢复后检查常用查询和授权路径成功，服务端错误率回落。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
