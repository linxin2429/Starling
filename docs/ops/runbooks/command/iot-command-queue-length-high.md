# Runbook：IotCommandQueueLengthHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandQueueLengthHigh` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandQueueLengthHigh
  expr: |
    max(iot_command_queue_length) > 1000000
  for: 10m
  labels:
    severity: warning
    service: command
  annotations:
    summary: "离线队列超过一百万条"
    description: "持续 10 分钟，当前 QUEUED {{ $value | humanize }} 条。"
    runbook_url: "docs/ops/runbooks/command/iot-command-queue-length-high.md"
```

## 2. 含义

离线队列超过一百万条。

## 3. 影响

排队与重试压力上升，租户可能出现队列满、淘汰或过期。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_command_queue_length
```

```promql
sum by (reason) (increase(iot_command_failures_total[10m]))
```

```promql
sum by (trigger, result) (rate(iot_command_dispatch_total[5m]))
```

按失败原因核对设备离线、未订阅、配额和淘汰。比较重连后补发速率、定时意图等待及队列标记。

## 6. 处置

限制异常批量下发，修复设备重连和订阅或恢复补发链路。按原始有效期与队列策略处理，勿批量延长过期时间。

恢复后确认队列回落且补发、过期、淘汰恢复正常比例。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
