# Runbook：IotCommandPartitionShortage

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandPartitionShortage` |
| 所属服务 | `command` |
| 严重级别 | critical |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2027-01-01，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandPartitionShortage
  expr: |
    max by (table) (iot_db_partman_future_partitions{table=~"command|broadcast|job_execution"}) < 2
  for: 1h
  labels:
    severity: critical
    service: command
  annotations:
    summary: "指令、广播或任务执行表未来分区少于两个月"
    description: "{{ $labels.table }} 未来可写分区当前有 {{ $value }} 个，已持续一小时。"
    runbook_url: "docs/ops/runbooks/command/iot-command-partition-shortage.md"
```

## 2. 含义

指令、广播或任务执行表未来分区少于两个月。

## 3. 影响

跨月后可能无法持久化新指令、广播或新任务的执行，现有记录仍可读取。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_db_partman_future_partitions{table=~"command|broadcast|job_execution"}
```

```promql
sum by (table) (increase(iot_db_partman_runs_total{table=~"command|broadcast|job_execution", result="ok"}[3h]))
```

在 command 库查看分区挂载，核对 finalize.command 租约和分区创建权限。

```sql
SELECT inhparent::regclass AS parent, inhrelid::regclass AS partition
FROM pg_inherits
WHERE inhparent IN ('command'::regclass, 'broadcast'::regclass, 'job_execution'::regclass)
ORDER BY 1, 2;
```

## 6. 处置

恢复分区维护权限和租约，核对待执行迁移后由获授权的迁移作业运行 `command migrate up` 补建。生产只前滚，不手工删除分区。

恢复后确认三张表均已按计划预建未来 3 个月的分区。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
