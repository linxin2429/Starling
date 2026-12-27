# Runbook：IotDataWriterCircuitOpen

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataWriterCircuitOpen` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataWriterCircuitOpen
  expr: |
    max(min_over_time(iot_data_tdengine_circuit_state[5m]) > 0
      and iot_data_tdengine_circuit_state offset 5m > 0
      and iot_data_tdengine_circuit_state > 0)
  labels:
    severity: warning
    service: data
  annotations:
    summary: "TDengine 写入熔断超过五分钟未关闭"
    description: "写入熔断连续 5 分钟未关闭，窗口最低状态值 {{ $value }}。1 表示恢复中，2 表示打开。"
    runbook_url: "docs/ops/runbooks/data/iot-data-writer-circuit-open.md"
```

## 2. 含义

TDengine 写入熔断超过五分钟未关闭。

## 3. 影响

多个时序消费者暂停或探测，EVENTS 缓冲逐步耗尽，可能传导至上行准入。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_data_tdengine_circuit_state
```

```promql
sum by (db, kind) (rate(iot_tdx_write_errors_total[5m]))
```

```promql
iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+"}
```

```promql
taos_dnodes_info_disk_used / (taos_dnodes_info_disk_total > 0)
```

确认状态 2 为打开、1 为恢复中、0 为关闭。磁盘满时读探测可能成功但实际写入继续失败，检查 dnode、磁盘、连接和写回执。

## 6. 处置

先恢复 TDengine 可写性，再观察退避探测与实际小批写入。按最短缓冲窗口限流或扩容，禁止强制拉取消耗重试次数。

恢复后确认所有实例状态稳定为 0，写入成功、积压下降且无大批死信。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
