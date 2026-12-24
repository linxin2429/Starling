# Runbook：IotCommandRrpcTimeoutWriteFailed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandRrpcTimeoutWriteFailed` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandRrpcTimeoutWriteFailed
  expr: |
    sum(increase(iot_command_rrpc_timeout_write_failures_total[10m])) > 0
  labels:
    severity: warning
    service: command
  annotations:
    summary: "同步等待结束时 TIMEOUT 写入失败"
    description: "10 分钟内有 {{ $value | humanize }} 次等待副本未能写入终态。"
    runbook_url: "docs/ops/runbooks/command/iot-command-rrpc-timeout-write-failed.md"
```

## 2. 含义

同步等待结束时 TIMEOUT 写入失败。

## 3. 影响

客户端可能已超时，指令记录仍待到期定时器或终结扫描处理。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance) (increase(iot_command_rrpc_timeout_write_failures_total[10m]))
```

```promql
iot_command_sync_inflight
```

```promql
iot_command_overdue
```

检查等待副本 PG 超时、连接池和事务冲突，按 mid 对照实际应答、同步等待结束与 rrpc 到期顺序。

## 6. 处置

恢复 PG 写入能力以及到期与扫描路径。以持久化终态为准，未知结果先核实设备执行状态，勿直接重放。

恢复后核对等待已结束的记录最终进入终态，逾期归零。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
