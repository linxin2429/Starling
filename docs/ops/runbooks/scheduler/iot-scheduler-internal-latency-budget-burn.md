# Runbook：IotSchedulerInternalLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerInternalLatencyBudgetBurn` |
| 所属服务 | `scheduler` |
| 严重级别 | warning |
| 负责人 | 数据面 scheduler |
| 值班组 | 数据面 scheduler |
| 看板 | 定时器 scheduler（`iot-scheduler`） |
| 关联 SLO | internal-latency（99%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotSchedulerInternalLatencyBudgetBurn
  expr: |
    (service:scheduler_internal_latency:ratio_rate1h > (14.4 * 0.01)
      and service:scheduler_internal_latency:ratio_rate5m > (14.4 * 0.01))
    or
    (service:scheduler_internal_latency:ratio_rate6h > (6 * 0.01)
      and service:scheduler_internal_latency:ratio_rate30m > (6 * 0.01))
    or
    (service:scheduler_internal_latency:ratio_rate1d > (3 * 0.01)
      and service:scheduler_internal_latency:ratio_rate2h > (3 * 0.01))
    or
    (service:scheduler_internal_latency:ratio_rate3d > (1 * 0.01)
      and service:scheduler_internal_latency:ratio_rate6h > (1 * 0.01))
  labels:
    severity: warning
    service: scheduler
  annotations:
    summary: "登记与取消超过 100 毫秒的比例持续超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍或 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-internal-latency-budget-burn.md"
```

## 2. 含义

登记与取消超过 100 毫秒的比例持续超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

调用方批量请求排队，离线防抖和指令定时登记可能退化。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-scheduler` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
histogram_quantile(0.99, sum by (le, grpc_method) (rate(grpc_server_handling_seconds_bucket{grpc_service="iot.scheduler.v1.InternalService"}[5m])))
```

```promql
histogram_quantile(0.99, sum by (le, pool) (rate(iot_db_tx_duration_seconds_bucket{service="scheduler"}[5m])))
```

比较 gRPC 与事务 P99，按批大小和调用方定位尖峰。检查连接池等待、长事务及定时器行锁竞争。

## 6. 处置

限制突发批量请求，协调阻塞事务的持有方结束长事务。根据数据库余量调整副本数，避免连接总数超出配额。

恢复后检查两方法的 100 毫秒桶占比及补偿队列。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml) · [服务设计](../../../design/scheduler.md) · [可观测性规范](../../../standards/observability.md)
