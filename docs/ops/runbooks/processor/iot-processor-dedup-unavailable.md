# Runbook：IotProcessorDedupUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorDedupUnavailable` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorDedupUnavailable
  expr: |
    sum(rate(iot_processor_dedup_errors_total[1m])) > 0
  for: 5m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "上行去重窗口持续不可用"
    description: "去重错误连续 5 分钟出现，近 1 分钟每秒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-dedup-unavailable.md"
```

## 2. 含义

上行去重窗口持续不可用。

## 3. 影响

设备重发的事件可能重复入库，基于事件触发的业务动作需要核查。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum(increase(iot_processor_dedup_errors_total[10m]))
```

```promql
sum by (result) (rate(iot_processor_dedup_total[5m]))
```

```promql
iot_processor_circuit_open{dependency="valkey"}
```

检查去重阶段延迟、Valkey 连接池和分片写权限，按消息标识抽查同一上报是否重复。

## 6. 处置

恢复去重存储和权限，保留原有窗口。通知下游核对重复事件与副作用，禁止无范围重放或清空去重键。

恢复后核对去重成功率、命中率和重复事件样本。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
