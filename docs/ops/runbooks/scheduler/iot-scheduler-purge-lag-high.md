# Runbook：IotSchedulerPurgeLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerPurgeLagHigh` |
| 所属服务 | `scheduler` |
| 严重级别 | warning |
| 负责人 | 数据面 scheduler |
| 值班组 | 数据面 scheduler |
| 看板 | 定时器 scheduler（`iot-scheduler`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotSchedulerPurgeLagHigh
  expr: |
    max(iot_scheduler_purge_lag_seconds) > 3600
  for: 30m
  labels:
    severity: warning
    service: scheduler
  annotations:
    summary: "已结束定时器超过保留期一小时仍未清理"
    description: "最老超期时间 {{ $value | humanizeDuration }}，已持续 30 分钟。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-purge-lag-high.md"
```

## 2. 含义

已结束定时器超过保留期一小时仍未清理。

## 3. 影响

表与索引膨胀会拖慢登记、扫描及自动清理。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-scheduler` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_scheduler_purge_lag_seconds
```

```promql
histogram_quantile(0.99, sum by (le, pool) (rate(iot_db_tx_duration_seconds_bucket{service="scheduler"}[5m])))
```

检查清理批次最近成功时间、受影响分片、长事务和 autovacuum 进展，确认清理账号与数据库容量。

## 6. 处置

解除阻塞后恢复小批量清理。协调 DBA 调整自动清理和 I/O 容量，避免大事务和提前删除仍受版本保留约束的行。

恢复后确认超期时间连续回落，业务事务 P99 未受清理影响。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml) · [服务设计](../../../design/scheduler.md) · [可观测性规范](../../../standards/observability.md)
