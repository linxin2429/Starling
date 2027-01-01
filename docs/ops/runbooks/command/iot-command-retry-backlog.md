# Runbook：IotCommandRetryBacklog

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandRetryBacklog` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandRetryBacklog
  expr: |
    max(iot_command_timer_intent_lag_seconds{kind="retry"}) > 60
  for: 10m
  labels:
    severity: warning
    service: command
  annotations:
    summary: "指令重试登记积压超过一分钟"
    description: "重试意图最长等待 {{ $value | humanizeDuration }}，已持续 10 分钟。"
    runbook_url: "docs/ops/runbooks/command/iot-command-retry-backlog.md"
```

## 2. 含义

指令重试登记积压超过一分钟。

## 3. 影响

- **确定没有写出的指令**重试推迟，可能到有效期仍未写出，队列持续增长。
- **结果未知的属性设置和自定义下行**可能错过首次下发后十分钟的重发窗口，以 `COMMAND_DELIVERY_UNKNOWN` 失败。
- **结果未知的服务调用**本来就不再重发，只是终结推迟，期间仍占用离线队列。推迟过久时由有效期终结，状态为 `STATE_EXPIRED`。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
max by (kind) (iot_command_timer_intent_lag_seconds)
```

```promql
sum by (reason) (increase(iot_command_failures_total[10m]))
```

```promql
sum by (outcome) (increase(iot_scheduler_timer_operations_total{caller="command"}[10m]))
```

若其他意图也积压，先查 scheduler。仅 retry 异常时从登记者 WARN 获取租户，检查大量在线设备是否未订阅下行 Topic，当前每个租户每秒最多登记 200 条。

## 6. 处置

修复设备订阅或限制异常来源的下发速率。调度器异常时先恢复正常登记，保持租户隔离，不通过放宽全局限速消化单租户积压。

恢复后跟踪 retry 最长等待回落、未订阅错误减少及到期终结正常。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
