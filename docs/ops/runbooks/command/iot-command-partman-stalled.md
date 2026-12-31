# Runbook：IotCommandPartmanStalled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandPartmanStalled` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2027-01-01，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandPartmanStalled
  expr: |
    sum by (table) (increase(iot_db_partman_runs_total{table=~"command|broadcast|job_execution", result="ok"}[3h])) == 0
    or absent(iot_db_partman_runs_total{table="command", result="ok"})
    or absent(iot_db_partman_runs_total{table="broadcast", result="ok"})
    or absent(iot_db_partman_runs_total{table="job_execution", result="ok"})
  for: 2h
  labels:
    severity: warning
    service: command
  annotations:
    summary: "指令分区维护长时间没有成功"
    description: "{{ $labels.table }} 连续 2 小时未检测到近 3 小时维护成功。判定值 {{ $value }}，0 表示成功次数为零，1 表示指标缺失。"
    runbook_url: "docs/ops/runbooks/command/iot-command-partman-stalled.md"
```

## 2. 含义

指令分区维护长时间没有成功。

## 3. 影响

未来分区耗尽或过期分区清理推迟，影响后续写入与保留期。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (table, result) (increase(iot_db_partman_runs_total{table=~"command|broadcast|job_execution"}[6h]))
```

```promql
iot_leader_is_leader{election=~"(finalize|cq-rebuild|outbox)[.]command"}
```

```promql
iot_db_partman_future_partitions{table=~"command|broadcast|job_execution"}
```

若仅 error 增加，查维护日志、DDL 权限和锁等待。如果两个结果均不增长，检查维护循环、抓取与 finalize.command。

若只有 `job_execution` 失败，核对平台连接及其读取 `job.id` 的授权。创建月份仍有任务时保留分区属于正常行为，维护轮次仍记成功。

## 6. 处置

恢复 leader 和维护权限，协调解除长事务阻塞。已有分区不足时同步执行[分区不足处置](iot-command-partition-shortage.md)。

恢复后确认两张表均出现新成功轮次，未来分区与保留期正确。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
