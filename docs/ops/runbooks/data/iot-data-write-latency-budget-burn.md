# Runbook：IotDataWriteLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataWriteLatencyBudgetBurn` |
| 所属服务 | `data` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | write-latency（99%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataWriteLatencyBudgetBurn
  expr: |
    (service:data_write_latency:ratio_rate1h > (14.4 * 0.01)
      and service:data_write_latency:ratio_rate5m > (14.4 * 0.01))
    or
    (service:data_write_latency:ratio_rate6h > (6 * 0.01)
      and service:data_write_latency:ratio_rate30m > (6 * 0.01))
  labels:
    severity: critical
    service: data
  annotations:
    summary: "事件发布至时序落库的一秒预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-write-latency-budget-burn.md"

- alert: IotDataWriteLatencyBudgetBurn
  expr: |
    (service:data_write_latency:ratio_rate1d > (3 * 0.01)
      and service:data_write_latency:ratio_rate2h > (3 * 0.01))
    or
    (service:data_write_latency:ratio_rate3d > (1 * 0.01)
      and service:data_write_latency:ratio_rate6h > (1 * 0.01))
  labels:
    severity: warning
    service: data
  annotations:
    summary: "事件发布至时序落库的一秒预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-write-latency-budget-burn.md"
```

## 2. 含义

事件发布至时序落库的一秒预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

近期历史数据查询可能滞后。完全停写期间不产生成功样本，恢复后积压补写也会触发。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
histogram_quantile(0.99, sum by (le, consumer) (rate(iot_data_writer_end_to_end_seconds_bucket[5m])))
```

```promql
sum by (consumer) (max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="data-writer-tdengine"}))
```

```promql
iot_data_tdengine_circuit_state
```

```promql
iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+"}
```

先核查存储是否刚恢复和 pending 是否下降，再区分排队、单批写入慢与 schema 补偿等待。

## 6. 处置

若处于补写且积压持续下降，保持稳定消费并核对缓冲水位。若仍在增长，先恢复存储、DDL 和写入能力，按容量逐步扩展。

恢复后确认写入成功速率赶上事件速率，补写结束后重新检查时延。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
