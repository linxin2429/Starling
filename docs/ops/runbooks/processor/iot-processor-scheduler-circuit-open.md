# Runbook：IotProcessorSchedulerCircuitOpen

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorSchedulerCircuitOpen` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorSchedulerCircuitOpen
  expr: |
    max(iot_processor_circuit_open{dependency="scheduler"}) == 1
  for: 1m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "上行处理侧调度熔断打开"
    description: "调度依赖的熔断标志为 {{ $value }}，已持续 1 分钟。离线防抖降级。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-scheduler-circuit-open.md"
```

## 2. 含义

上行处理侧调度熔断打开。

## 3. 影响

离线直接降级，CONNECT 跳过取消。旧定时器仍可能到期。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_processor_circuit_open{dependency="scheduler"}
```

```promql
sum(increase(iot_processor_timer_cancel_failures_total[10m]))
```

```promql
sum by (cause) (increase(iot_processor_debounce_degraded_total[10m]))
```

比较 scheduler 的就绪、内部方法拒绝和调用时延。查 processor.ScheduleTimers 和超时原因，区分网络与服务端故障。

## 6. 处置

恢复调用身份、网络与调度连接池。等待半开成功，保留旧定时器的会话复核机制。

恢复后确认下线可登记、上线能取消，熔断关闭。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
