# Runbook：IotDataWriteLatencyHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataWriteLatencyHigh` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataWriteLatencyHigh
  expr: |
    histogram_quantile(0.99, sum by (le) (rate(iot_tdx_write_duration_seconds_bucket[5m]))) > 1
  for: 5m
  labels:
    severity: warning
    service: data
  annotations:
    summary: "TDengine 单批写入 P99 超过一秒"
    description: "批次写入 P99 为 {{ $value | humanizeDuration }}，连续 5 分钟超标。"
    runbook_url: "docs/ops/runbooks/data/iot-data-write-latency-high.md"
```

## 2. 含义

TDengine 单批写入 P99 超过一秒。

## 3. 影响

写入吞吐下降，分区积压可能快速增长。该指标含重试，与事件端到端时延不同。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
histogram_quantile(0.99, sum by (le, db, stable_kind) (rate(iot_tdx_write_duration_seconds_bucket[5m])))
```

```promql
histogram_quantile(0.99, sum by (le, stable_kind) (rate(iot_tdx_batch_rows_bucket[5m])))
```

```promql
sum by (db, kind) (rate(iot_tdx_write_errors_total[5m]))
```

```promql
iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+"}
```

比较批量大小、错误重试、STMT 缓存和各 dnode 的磁盘与 CPU，确认是否集中于单库或表类型。

## 6. 处置

优先解除 dnode 资源与网络瓶颈，按容量调整批写并发，避免在存储拥塞时继续放大写入压力。

恢复后检查实际吞吐和单批 P99，确认 pending 不再增长。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
