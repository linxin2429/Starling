# Runbook：IotCommandTimerQuotaExceeded

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandTimerQuotaExceeded` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandTimerQuotaExceeded
  expr: |
    sum(increase(iot_command_timer_quota_exceeded_total[10m])) > 0
  labels:
    severity: warning
    service: command
  annotations:
    summary: "指令定时器达到租户配额"
    description: "10 分钟内出现 {{ $value | humanize }} 次 QUOTA_EXCEEDED。"
    runbook_url: "docs/ops/runbooks/command/iot-command-timer-quota-exceeded.md"
```

## 2. 含义

指令定时器达到租户配额。

## 3. 影响

该租户的意图被隔离退避，重试、补发和终结时效可能下降。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (outcome) (increase(iot_scheduler_timer_operations_total{caller="command"}[10m]))
```

```promql
iot_scheduler_timers_pending
```

```promql
max by (kind) (iot_command_timer_intent_lag_seconds)
```

按登记日志找到受影响租户，比较登记和取消条目数，核对未终结指令和已经完成但取消未登记的存量。

## 6. 处置

限制异常创建速率并恢复取消路径，等待自动退避重试。确认合理业务增长且容量充足后才调整该租户配额。

恢复后确认后续登记成功，配额拒绝停止且其他租户未受影响。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
