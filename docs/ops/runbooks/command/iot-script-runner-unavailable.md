# Runbook：IotScriptRunnerUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptRunnerUnavailable` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptRunnerUnavailable
  expr: |
    max by (job, pool) (iot_scriptclient_pool_circuit_open{job="command"}) == 1
  for: 2m
  labels:
    severity: warning
    service: command
  annotations:
    summary: "command 调用脚本执行池受阻"
    description: "{{ $labels.job }} 到 {{ $labels.pool }} 的熔断已持续 2 分钟，打开标志为 {{ $value }}。"
    runbook_url: "docs/ops/runbooks/command/iot-script-runner-unavailable.md"
```

## 2. 含义

command 调用脚本执行池受阻。

## 3. 影响

同步下行返回 UNAVAILABLE。异步指令由 CREATED 终结扫描或 QUEUED 的 retry 定时器重新投递。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_scriptclient_pool_circuit_open{job="command"}
```

```promql
iot_script_worker_busy / (iot_script_worker_slots > 0)
```

```promql
sum by (pool, reason) (rate(iot_script_rejections_total[5m]))
```

先查目标池就绪、调用方身份与网络，再按池比较执行槽位占用和拒绝原因。平台转存增加但池未熔断时重点查容量，租户过载单独处理。

## 6. 处置

恢复目标池的连接和就绪副本。槽位或 CPU 不足时只扩受影响池，迁出慢租户。保持池映射一致，避免绕过脚本直接投递。

恢复后观察调用方半开探测、积压与重试回落，确认其他池无新增故障。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
