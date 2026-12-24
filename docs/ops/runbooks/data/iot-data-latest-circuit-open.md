# Runbook：IotDataLatestCircuitOpen

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataLatestCircuitOpen` |
| 所属服务 | `data` |
| 严重级别 | critical |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataLatestCircuitOpen
  expr: |
    max(iot_data_valkey_circuit_open) == 1
  for: 2m
  labels:
    severity: critical
    service: data
  annotations:
    summary: "最新值写入的 Valkey 熔断打开"
    description: "data-writer-latest 的 Valkey 熔断标志为 {{ $value }}，已连续 2 分钟不能正常写入。"
    runbook_url: "docs/ops/runbooks/data/iot-data-latest-circuit-open.md"
```

## 2. 含义

最新值写入的 Valkey 熔断打开。

## 3. 影响

读写均不可用时查询改读历史库。只读或写满时仍可能读到旧值。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_data_valkey_circuit_open
```

```promql
sum by (consumer) (max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="data-writer-latest"}))
```

```promql
sum by (result) (increase(iot_data_latest_backfills_total[10m]))
```

```promql
sum by (query, result) (rate(iot_data_queries_total[5m]))
```

核对各分片写权限、只读状态和内存，比较缓存最新采样时间与历史存储。不能用普通读成功作为写入恢复证据。

## 6. 处置

恢复主节点与写入容量，等待按采样时间补写。保留现有版本和时序比较，禁止清空全部租户缓存。

恢复后核对最新值与历史样本时间、补写进度以及回退比例。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
