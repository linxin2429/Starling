# Runbook：IotScriptRunnerUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptRunnerUnavailable` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptRunnerUnavailable
  expr: |
    max by (job, pool) (iot_scriptclient_pool_circuit_open{job="processor"}) == 1
    or sum by (job, pool) (rate(iot_processor_script_retry_total{reason="platform"}[1m])) > 0
  for: 2m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "processor 调用脚本执行池受阻"
    description: "{{ $labels.job }} 到 {{ $labels.pool }} 已连续 2 分钟不可用。当前值 {{ $value | humanize }} 在熔断打开时为 1，否则为每秒平台故障转存数。"
    runbook_url: "docs/ops/runbooks/processor/iot-script-runner-unavailable.md"
```

## 2. 含义

processor 调用脚本执行池受阻。

## 3. 影响

该池的脚本消息暂存 SCRIPT_RETRY，缓冲写满将暂停全量上行。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_scriptclient_pool_circuit_open{job="processor"}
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

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
