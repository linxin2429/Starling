# Runbook：IotScriptAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptAvailabilityBudgetBurn` |
| 所属服务 | `script` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | availability（99.9%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptAvailabilityBudgetBurn
  expr: |
    (service:script_availability:ratio_rate1h > (14.4 * 0.001)
      and service:script_availability:ratio_rate5m > (14.4 * 0.001))
    or
    (service:script_availability:ratio_rate6h > (6 * 0.001)
      and service:script_availability:ratio_rate30m > (6 * 0.001))
  labels:
    severity: critical
    service: script
  annotations:
    summary: "脚本内部接口的可用性预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/script/iot-script-availability-budget-burn.md"

- alert: IotScriptAvailabilityBudgetBurn
  expr: |
    (service:script_availability:ratio_rate1d > (3 * 0.001)
      and service:script_availability:ratio_rate2h > (3 * 0.001))
    or
    (service:script_availability:ratio_rate3d > (1 * 0.001)
      and service:script_availability:ratio_rate6h > (1 * 0.001))
  labels:
    severity: warning
    service: script
  annotations:
    summary: "脚本内部接口的可用性预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/script/iot-script-availability-budget-burn.md"
```

## 2. 含义

脚本内部接口的可用性预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

平台失败使透传消息转存、同步下行失败，草稿验证也可能受阻。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.script.v1.InternalService"}[5m]))
```

```promql
sum by (pool, reason) (increase(iot_script_rejections_total[10m]))
```

```promql
sum by (pool, result) (increase(iot_script_source_loads_total[10m]))
```

按方法与返回码核对平台类失败。比较源码回源和整批拒绝，排除按租户计费的业务错误，定位受影响的池。

## 6. 处置

恢复 product 回源、鉴权与执行槽位，按池逐步增加可用副本。避免同时重启导致全部源码缓存失效。

恢复后比较四种方法的服务端失败率和调用方的转存速度。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
