# Runbook：IotProcessorProductCircuitOpen

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorProductCircuitOpen` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorProductCircuitOpen
  expr: |
    max(iot_processor_product_circuit_open) == 1
  for: 1m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "processor 的产品配置熔断打开"
    description: "product 的熔断标志为 {{ $value }}，已持续 1 分钟。上行和脚本重试拉取暂停。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-product-circuit-open.md"
```

## 2. 含义

processor 的产品配置熔断打开。

## 3. 影响

无法解析或复核产品配置，普通上行与脚本重试均可能积压。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_processor_product_circuit_open
```

```promql
sum by (result) (rate(iot_productclient_refreshes_total{service="processor"}[5m]))
```

```promql
histogram_quantile(0.99, sum by (le, stage) (rate(iot_processor_batch_stage_duration_seconds_bucket[5m])))
```

从 WARN 定位最近失败的产品与错误原因，比较 resolve、recheck 耗时和 product 内部身份校验结果。

## 6. 处置

恢复产品解析、网络和调用授权。保留缓存版本检查，避免用旧配置绕过复核，等待半开探测。

恢复后核对产品刷新成功、上行及脚本重试恢复拉取。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
