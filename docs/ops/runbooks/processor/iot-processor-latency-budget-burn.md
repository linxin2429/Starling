# Runbook：IotProcessorLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorLatencyBudgetBurn` |
| 所属服务 | `processor` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | process-latency（99%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorLatencyBudgetBurn
  expr: |
    (service:processor_process_latency:ratio_rate1h > (14.4 * 0.01)
      and service:processor_process_latency:ratio_rate5m > (14.4 * 0.01))
    or
    (service:processor_process_latency:ratio_rate6h > (6 * 0.01)
      and service:processor_process_latency:ratio_rate30m > (6 * 0.01))
  labels:
    severity: critical
    service: processor
  annotations:
    summary: "上行事件处理的一秒时延预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-latency-budget-burn.md"

- alert: IotProcessorLatencyBudgetBurn
  expr: |
    (service:processor_process_latency:ratio_rate1d > (3 * 0.01)
      and service:processor_process_latency:ratio_rate2h > (3 * 0.01))
    or
    (service:processor_process_latency:ratio_rate3d > (1 * 0.01)
      and service:processor_process_latency:ratio_rate6h > (1 * 0.01))
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "上行事件处理的一秒时延预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-latency-budget-burn.md"
```

## 2. 含义

上行事件处理的一秒时延预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

设备事件到达应用和时序库变慢，最新值、状态与实时订阅可能滞后。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
histogram_quantile(0.99, sum by (le, source) (rate(iot_processor_process_duration_seconds_bucket[5m])))
```

```promql
histogram_quantile(0.99, sum by (le, stage) (rate(iot_processor_batch_stage_duration_seconds_bucket[5m])))
```

```promql
max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="processor-uplink"})
```

先对比 uplink 和 script_retry。按处理阶段区分排队、脚本、解析、去重、复核与发布延迟，注意连接事件不计入处理时延。

## 6. 处置

先恢复暂停消费的依赖。单池转存为主时增加对应脚本容量，正常上行仍积压时核对各分区与 processor 副本余量再扩容。

恢复后确认积压回落且两种来源的长短窗口错误比例均下降。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
