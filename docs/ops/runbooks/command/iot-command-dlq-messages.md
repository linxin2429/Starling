# Runbook：IotCommandDlqMessages

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandDlqMessages` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandDlqMessages
  expr: |
    sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{svc="command"}[5m])) > 0
  labels:
    severity: warning
    service: command
  annotations:
    summary: "指令消费者新增死信"
    description: "{{ $labels.consumer }} 因 {{ $labels.reason }} 在 5 分钟内新增 {{ $value | humanize }} 条死信。"
    runbook_url: "docs/ops/runbooks/command/iot-command-dlq-messages.md"
```

## 2. 含义

指令消费者新增死信。

## 3. 影响

应答、确认、上线补发或到期事件可能未处理，部分指令将延后终结。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{svc="command"}[5m]))
```

```promql
sum by (consumer) (max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer=~"command-(reply|delivery|status|timer)"}))
```

按消费端与原因核对契约、租户归属、重试耗尽和当前终态。检查死信可重放判定及原始 mid。

## 6. 处置

先修复故障，再由具有权限的操作员按可重放判定小批处理。涉及设备副作用时先确认执行结果，禁止直接向原 subject 发布复制消息。

恢复后抽查恢复后的终态和审计，死信不再增长。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
