# Runbook：IotProcessorDebounceDegraded

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorDebounceDegraded` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorDebounceDegraded
  expr: |
    sum by (cause) (increase(iot_processor_debounce_degraded_total{cause!="session_read"}[10m])) > 0
  for: 2m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "离线防抖登记降级"
    description: "{{ $labels.cause }} 在近 10 分钟引起 {{ $value | humanize }} 次离线防抖降级，增长信号持续 2 分钟。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-debounce-degraded.md"
```

## 2. 含义

离线防抖登记降级。

## 3. 影响

需要等待防抖的设备可能立即产出 OFFLINE，短时重连会造成状态抖动。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (cause) (increase(iot_processor_debounce_degraded_total[10m]))
```

```promql
sum by (outcome) (increase(iot_scheduler_timer_operations_total{caller="processor"}[10m]))
```

根据 scheduler、quota 或 product_config 区分登记超时、配额拒绝和产品配置读取失败。比较调度 RPC 与防抖登记耗时。

## 6. 处置

恢复 scheduler 和产品配置。超额时定位未取消定时器的来源，修复取消链路，避免直接提高全部租户配额。

恢复后确认 scheduled 恢复增长，抽查短时间重连不再产生异常离线事件。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
