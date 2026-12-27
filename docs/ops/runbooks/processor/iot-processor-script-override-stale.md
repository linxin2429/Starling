# Runbook：IotProcessorScriptOverrideStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorScriptOverrideStale` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorScriptOverrideStale
  expr: |
    sum(rate(iot_processor_script_override_sync_failures_total[1m])) > 0
  for: 5m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "脚本人工干预同步持续失败"
    description: "控制表轮询连续 5 分钟出现失败，近 1 分钟每秒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-script-override-stale.md"
```

## 2. 含义

脚本人工干预同步持续失败。

## 3. 影响

部分副本仍使用旧状态，人工隔离或解除隔离可能未生效。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance) (increase(iot_processor_script_override_sync_failures_total[10m]))
```

```promql
iot_processor_script_overrides
```

比较各实例控制表读取与计数，按产品和版本查询当前人工干预。记录数含已更新版本，不能单凭总量确认生效。

## 6. 处置

恢复数据库读取与控制表权限。核对轮询过程后，按需逐个摘除仍不一致的副本，保留审计和控制表。

恢复后核对所有实例完成新一轮同步，目标版本处理符合已审批操作。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
