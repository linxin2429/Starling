# Runbook：IotCommandQueueRebuildFailing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandQueueRebuildFailing` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandQueueRebuildFailing
  expr: |
    sum(increase(iot_command_queue_rebuilds_total{result="error"}[10m])) > 0
    or max(
        min_over_time(iot_command_queue_markers_not_ready[5m]) > 0
        and iot_command_queue_markers_not_ready offset 5m > 0
        and iot_command_queue_markers_not_ready > 0
      )
  labels:
    severity: warning
    service: command
  annotations:
    summary: "离线队列重建失败或代标记长期未就绪"
    description: "队列重建异常。当前值 {{ $value | humanize }} 优先表示近 10 分钟错误次数，无错误时表示连续 5 分钟未就绪的代标记数。"
    runbook_url: "docs/ops/runbooks/command/iot-command-queue-rebuild-failing.md"
```

## 2. 含义

离线队列重建失败或代标记长期未就绪。

## 3. 影响

Valkey 离线索引与数据库中的指令可能不一致，补发可能遗漏。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (cause, result) (increase(iot_command_queue_rebuilds_total[10m]))
```

```promql
iot_command_queue_markers_not_ready
```

```promql
sum by (kind) (increase(iot_command_queue_repaired_total[10m]))
```

对照 marker_missing 和 periodic 两类重建及 cq-rebuild.command 租约，核对 PG 扫描失败、Valkey 可写性和代标记失效原因。

## 6. 处置

恢复 PG 和 Valkey，等待当前 leader 按数据库状态补齐成员与重试触发器。禁止手动置 ready 或直接清空索引。

恢复后确认未就绪标记为零且后续周期重建成功。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
