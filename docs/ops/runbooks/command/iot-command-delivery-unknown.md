# Runbook：IotCommandDeliveryUnknown

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandDeliveryUnknown` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandDeliveryUnknown
  expr: |
    sum(increase(iot_command_failures_total{reason="COMMAND_DELIVERY_UNKNOWN"}[10m])) > 100
  labels:
    severity: warning
    service: command
  annotations:
    summary: "下发结果未知的指令十分钟内超过 100 条"
    description: "当前约 {{ $value | humanize }} 条无法确认写出结果。"
    runbook_url: "docs/ops/runbooks/command/iot-command-delivery-unknown.md"
```

## 2. 含义

下发结果未知的指令十分钟内超过 100 条。

## 3. 影响

设备可能已执行操作，盲目重试会带来重复副作用。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (reason) (increase(iot_command_failures_total[10m]))
```

```promql
sum by (trigger, result) (rate(iot_command_dispatch_total[5m]))
```

```promql
sum by (result) (increase(iot_connector_downlink_results_total[10m]))
```

按 mid 关联 command.dispatch、connector 写出和 delivery 事件，核对节点退出、超时或网络分区。区分设备应答超时和写出结果未知。

## 6. 处置

恢复节点通信和 command-delivery 消费。对不可重复操作先向设备侧核验，按既定重试策略处理，禁止手工批量重发。

恢复后核查新指令结果可确认，历史未知记录已有可追踪的处理结论。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
