# Runbook：IotCommandTimerIntentQuarantined

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandTimerIntentQuarantined` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandTimerIntentQuarantined
  expr: |
    max(iot_command_timer_intents{state="quarantined"}) > 0
  labels:
    severity: warning
    service: command
  annotations:
    summary: "scheduler 拒绝指令定时器内容"
    description: "当前 {{ $value | humanize }} 条非法意图被隔离，需修复生产逻辑。"
    runbook_url: "docs/ops/runbooks/command/iot-command-timer-intent-quarantined.md"
```

## 2. 含义

scheduler 拒绝指令定时器内容。

## 3. 影响

被隔离的登记不再正常重试，相关指令可能无法按计划处理。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_command_timer_intents
```

```promql
max by (kind) (iot_command_timer_intent_lag_seconds)
```

```promql
sum by (outcome) (increase(iot_scheduler_timer_operations_total{caller="command"}[10m]))
```

从登记者日志核对拒绝原因和定时器种类，对照 scheduler 的键、版本、载荷及到期时间校验规则。排除配额退避。

## 6. 处置

修复意图构造或版本兼容问题。由服务负责人按业务状态核对受影响记录，先修复再受控恢复，禁止当作 outbox 死信直接放回。

恢复后抽查有效意图被接受、隔离记录得到处置且无新增。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
