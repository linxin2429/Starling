# Runbook：IotCommandOverdue

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandOverdue` |
| 所属服务 | `command` |
| 严重级别 | critical |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandOverdue
  expr: |
    max(iot_command_overdue) > 0
  for: 2m
  labels:
    severity: critical
    service: command
  annotations:
    summary: "超过截止时间 90 秒的指令仍未终结"
    description: "逾期 {{ $value | humanize }} 条，已持续 2 分钟。"
    runbook_url: "docs/ops/runbooks/command/iot-command-overdue.md"
```

## 2. 含义

超过截止时间 90 秒的指令仍未终结。

## 3. 影响

设备操作可能已执行，但调用方看到的指令长期处于非终态。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_command_overdue
```

```promql
iot_leader_is_leader{election=~"(finalize|cq-rebuild|outbox)[.]command"}
```

```promql
max by (kind) (iot_command_timer_intent_lag_seconds)
```

```promql
sum by (consumer) (max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="command-timer"}))
```

核对 finalize.command 租约、终结扫描错误、数据库事务与到期意图，检查 command-timer 和 scheduler 是否延迟。

## 6. 处置

恢复终结扫描、意图登记及定时器消费。保留终态的条件更新，禁止批量改状态或针对未知结果重发。

恢复后确认连续两轮统计无逾期，抽查同步 TIMEOUT 和异步到期记录。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
