# Runbook：IotSchedulerPendingHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerPendingHigh` |
| 所属服务 | `scheduler` |
| 严重级别 | warning |
| 负责人 | 数据面 scheduler |
| 值班组 | 数据面 scheduler |
| 看板 | 定时器 scheduler（`iot-scheduler`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotSchedulerPendingHigh
  expr: |
    sum(iot_scheduler_timers_pending) > 2000000
  for: 10m
  labels:
    severity: warning
    service: scheduler
  annotations:
    summary: "待触发定时器总量超过 200 万"
    description: "已持续 10 分钟，当前存量 {{ $value | humanize }}。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-pending-high.md"
```

## 2. 含义

待触发定时器总量超过 200 万。

## 3. 影响

存量超过估算稳态约三倍，继续增长可能耗尽租户配额或挤压数据库。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-scheduler` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_scheduler_timers_pending
```

```promql
sum by (caller, outcome) (increase(iot_scheduler_timer_operations_total[10m]))
```

```promql
iot_command_timer_intent_lag_seconds
```

对比 command 的取消意图滞后和登记、取消条目速率，区分漏取消、登记方异常增长和到期未投递。

## 6. 处置

优先恢复投递和 command 取消分发。对只登记不取消的调用方限流并修复终态清理，禁止批量删除有效 pending 记录。

恢复后持续观察至少十分钟，确认存量回到容量基线且不再上升。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml) · [服务设计](../../../design/scheduler.md) · [可观测性规范](../../../standards/observability.md)
