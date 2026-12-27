# Runbook：IotCommandReplyUnmatchedSpike

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandReplyUnmatchedSpike` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandReplyUnmatchedSpike
  expr: |
    sum(increase(iot_command_reply_unmatched_total[10m])) > 100
      and sum(increase(iot_command_reply_unmatched_total[10m])) / (sum(increase(iot_mq_messages_handled_total{consumer="command-reply", result="ack"}[10m])) > 0) > 0.2
  labels:
    severity: warning
    service: command
  annotations:
    summary: "无法归属的设备应答同时超过 100 条和 20%"
    description: "10 分钟内约 {{ $value | humanize }} 条应答未匹配，分母为 command-reply 已确认数。"
    runbook_url: "docs/ops/runbooks/command/iot-command-reply-unmatched-spike.md"
```

## 2. 含义

无法归属的设备应答同时超过 100 条和 20%。

## 3. 影响

合法应答可能无法结束等待，伪造或错误归属的应答会被拒绝。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum(increase(iot_command_reply_unmatched_total[10m]))
```

```promql
sum(increase(iot_mq_messages_handled_total{consumer="command-reply", result="ack"}[10m]))
```

```promql
sum by (result) (increase(iot_command_results_total[10m]))
```

核查应答中的 command_mid 或 numeric_id 与设备归属，排查旧会话、SDK 实现、迟到消息和模拟器流量。不得为匹配应答放宽设备校验。

## 6. 处置

修复上游应答构造，疑似伪造时转安全调查。仅在已核准用无对应指令应答补足流量的模拟器压测期间，对本告警按测试集群和结束时间设置静默。

恢复后结束压测时移除静默，核对正常请求与应答的匹配率。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
