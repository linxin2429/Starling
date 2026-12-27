# Runbook：IotCommandResendDegraded

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandResendDegraded` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandResendDegraded
  expr: |
    sum(increase(iot_command_status_resend_degraded_total[10m])) > 0
    or max(
        min_over_time(iot_command_timer_intent_lag_seconds{kind!="retry"}[2m]) > 60
        and iot_command_timer_intent_lag_seconds{kind!="retry"} offset 2m > 60
        and iot_command_timer_intent_lag_seconds{kind!="retry"} > 60
      )
  labels:
    severity: warning
    service: command
  annotations:
    summary: "状态补发降级或非 retry 意图等待过久"
    description: "补发降级。当前值 {{ $value | humanize }} 优先表示近 10 分钟改写意图次数，未发生改写时表示非 retry 意图近 2 分钟最短等待秒数。"
    runbook_url: "docs/ops/runbooks/command/iot-command-resend-degraded.md"
```

## 2. 含义

状态补发降级或非 retry 意图等待过久。

## 3. 影响

在线设备的补发、同步超时或到期登记推迟，指令可能错过有效期。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum(increase(iot_command_status_resend_degraded_total[10m]))
```

```promql
max by (kind) (iot_command_timer_intent_lag_seconds)
```

```promql
sum by (outcome) (increase(iot_scheduler_timer_operations_total{caller="command"}[10m]))
```

核对 command-status 的直接登记失败和意图分发日志，区分 scheduler 拒绝、无可用实例、意图锁竞争与平台账号问题。

## 6. 处置

恢复 scheduler 和 finalize.command 登记者。保留 PG 意图并允许自动补登记，勿绕开会话 epoch 重复触发补发。

恢复后检查非 retry 意图滞后下降，设备重连后能正常补发。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
