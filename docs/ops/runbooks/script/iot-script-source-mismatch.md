# Runbook：IotScriptSourceMismatch

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptSourceMismatch` |
| 所属服务 | `script` |
| 严重级别 | critical |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptSourceMismatch
  expr: |
    sum by (pool) (increase(iot_script_source_loads_total{result="mismatch"}[10m])) > 0
  labels:
    severity: critical
    service: script
  annotations:
    summary: "脚本源码与版本或摘要不一致"
    description: "池 {{ $labels.pool }} 10 分钟内发生 {{ $value | humanize }} 次不一致，立即核查死信容量。"
    runbook_url: "docs/ops/runbooks/script/iot-script-source-mismatch.md"
```

## 2. 含义

脚本源码与版本或摘要不一致。

## 3. 影响

相关上行落入 DLQ。512 MiB 流写满时丢弃最旧记录，单产品每秒 100 条时可能约 1.5 小时写满。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (pool, result) (increase(iot_script_source_loads_total[10m]))
```

```promql
sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{svc="processor"}[10m]))
```

```promql
iot_mq_stream_buffer_seconds{stream="DLQ"}
```

从 ERROR 核对租户、产品和版本，联系 product 确认版本与摘要及发布审计。检查 DLQ 剩余窗口和可重放记录。

## 6. 处置

立即通知租户重新发布有效版本，或先经调用方管理入口打开该版本熔断。修复并核实目标版本后按授权小批重放 DLQ，保留审计证据。

恢复后核对重放结果、重复检测和 DLQ 水位，确认无新增 mismatch。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
