# Runbook：IotCommandStatsMissing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandStatsMissing` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandStatsMissing
  expr: |
    absent(iot_command_overdue)
  for: 5m
  labels:
    severity: warning
    service: command
  annotations:
    summary: "指令运行统计连续五分钟缺失"
    description: "统计缺失标志为 {{ $value }}。逾期、队列和定时器意图的积压量均未知。"
    runbook_url: "docs/ops/runbooks/command/iot-command-stats-missing.md"
```

## 2. 含义

指令运行统计连续五分钟缺失。

## 3. 影响

积压与逾期告警失去依据，故障期间 SLA 统计不完整。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_leader_is_leader{election=~"(finalize|cq-rebuild|outbox)[.]command"}
```

```promql
up{service="command"}
```

```promql
timestamp(iot_command_overdue)
```

核查各副本抓取状态、cq-rebuild.command 是否有持有者以及平台账号最近统计错误。换主期间确认新 leader 完成首次读取。

## 6. 处置

优先恢复 Prometheus 抓取或修复租约、数据库读权限。统计缺失期间从受控业务查询核验逾期，避免用常量零填补。

恢复后确认每分钟统计重新出现，再评估相关积压和终结告警。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
