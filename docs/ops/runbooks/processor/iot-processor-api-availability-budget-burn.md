# Runbook：IotProcessorApiAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorApiAvailabilityBudgetBurn` |
| 所属服务 | `processor` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | api-availability（99.5%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorApiAvailabilityBudgetBurn
  expr: |
    (service:processor_api_availability:ratio_rate1h > (14.4 * 0.005)
      and service:processor_api_availability:ratio_rate5m > (14.4 * 0.005))
    or
    (service:processor_api_availability:ratio_rate6h > (6 * 0.005)
      and service:processor_api_availability:ratio_rate30m > (6 * 0.005))
  labels:
    severity: critical
    service: processor
  annotations:
    summary: "脚本熔断管理接口可用性预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-api-availability-budget-burn.md"

- alert: IotProcessorApiAvailabilityBudgetBurn
  expr: |
    (service:processor_api_availability:ratio_rate1d > (3 * 0.005)
      and service:processor_api_availability:ratio_rate2h > (3 * 0.005))
    or
    (service:processor_api_availability:ratio_rate3d > (1 * 0.005)
      and service:processor_api_availability:ratio_rate6h > (1 * 0.005))
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "脚本熔断管理接口可用性预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-api-availability-budget-burn.md"
```

## 2. 含义

脚本熔断管理接口可用性预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

运维人员可能无法查询、隔离或恢复有问题的脚本版本。上行消费本身可能仍正常。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.processor.v1.ProcessorScriptCircuitService"}[5m]))
```

```promql
sum(increase(iot_processor_script_override_sync_failures_total[10m]))
```

```promql
sum(increase(iot_processor_audit_result_failures_total[10m]))
```

区分查询和写入失败，核对 product 版本复核、控制表写入、审计服务及轮询。超时操作按请求标识核对结果。

## 6. 处置

恢复数据库、产品查询与审计通道。读取当前人工干预状态，确认尚未生效才重新执行已审批操作。

恢复后复核管理接口返回、各副本同步状态与前后两条审计。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
