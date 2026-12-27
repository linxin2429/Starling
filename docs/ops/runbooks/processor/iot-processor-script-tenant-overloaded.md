# Runbook：IotProcessorScriptTenantOverloaded

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorScriptTenantOverloaded` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorScriptTenantOverloaded
  expr: |
    sum by (pool) (rate(iot_processor_script_retry_total{reason="tenant_overload"}[1m])) > 0
  for: 10m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "租户脚本过载持续转存"
    description: "池 {{ $labels.pool }} 的租户过载转存已持续 10 分钟，近 1 分钟每秒 {{ $value | humanize }} 条。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-script-tenant-overloaded.md"
```

## 2. 含义

租户脚本过载持续转存。

## 3. 影响

该租户的消息延后执行，超出转存上限的消息返回 6801。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (pool, reason) (rate(iot_processor_script_retry_total[5m]))
```

```promql
sum by (pool) (rate(iot_processor_script_overload_rejected_total[5m]))
```

```promql
histogram_quantile(0.99, sum by (le, pool) (rate(iot_script_exec_duration_seconds_bucket[5m])))
```

从限频 WARN 定位租户、池和单条平均耗时。比较流量增长与脚本发布记录，区分脚本变慢和正常流量超出名额。

## 6. 处置

慢脚本通知租户优化。流量超出共享池预算时按设计第 6.8 节重算名额并迁往专属池，需立即止损时按版本打开调用方熔断。

恢复后核对过载转存和 6801 拒绝回落，其他租户时延正常。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
