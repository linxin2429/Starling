# Runbook：IotDataWriteErrors

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataWriteErrors` |
| 所属服务 | `data` |
| 严重级别 | critical |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataWriteErrors
  expr: |
    (sum(rate(iot_tdx_write_errors_total{kind!~"expired|invalid"}[5m]))
      / (sum(rate(iot_tdx_write_duration_seconds_count[5m])) > 0)) > 0.01
    or (sum(rate(iot_tdx_write_errors_total{kind="invalid"}[5m]))
      / ((sum(rate(iot_tdx_write_rows_total[5m])) or vector(0)) + sum(rate(iot_tdx_write_errors_total{kind="invalid"}[5m])))) > 0.01
  for: 5m
  labels:
    severity: critical
    service: data
  annotations:
    summary: "TDengine 批次或行写入错误率超过 1%"
    description: "排除 expired，任一错误率持续 5 分钟超标，比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-write-errors.md"
```

## 2. 含义

TDengine 批次或行写入错误率超过 1%。

## 3. 影响

错误可能导致数据延迟、部分行丢弃或进入死信。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (db, kind) (rate(iot_tdx_write_errors_total[5m]))
```

```promql
sum by (db, stable_kind) (rate(iot_tdx_write_rows_total[5m]))
```

```promql
sum by (db, stable_kind) (rate(iot_tdx_write_duration_seconds_count[5m]))
```

按 TD-62 区分批错误与 invalid 行。批错误除以批次总数，invalid 除以已写行加 invalid 行。按库、类别核对连接、结构、取消和非法值，过期行单独评估。

## 6. 处置

恢复写入通道和 schema 管理器，非法数据由生产方修正。按消费结果核查死信，避免重放超出 KEEP 的过期数据。

恢复后确认批次和行错误率均低于阈值，并有正常写入样本。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
