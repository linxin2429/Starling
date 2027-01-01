# Runbook：IotProcessorTimerSessionDegraded

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorTimerSessionDegraded` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorTimerSessionDegraded
  expr: |
    sum(increase(iot_processor_debounce_degraded_total{cause="session_read"}[10m])) > 0
  for: 2m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "防抖到期复核会话读取失败"
    description: "近 10 分钟出现 {{ $value | humanize }} 次 session_read 降级。增长信号持续 2 分钟，读取失败时直接产生 OFFLINE。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-timer-session-degraded.md"
```

## 2. 含义

防抖到期复核时，读取会话或接入节点的租约失败。

## 3. 影响

设备已经重连时仍可能收到过时的离线状态。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (cause) (increase(iot_processor_debounce_degraded_total[10m]))
```

```promql
iot_processor_circuit_open{dependency="valkey"}
```

```promql
sum by (pool) (increase(iot_cache_pool_timeouts_total{service="processor"}[10m]))
```

核对 Valkey 分片、读取权限、超时与本地熔断。processor 账号需要 `iot:sess:*` 和 `iot:node:index` 的只读权限，升级时漏配后者会在设备重连时持续降级，`ACL LOG` 可以看到被拒绝的 `iot:node:index`。按同一会话 epoch 核查到期事件和重新上线的先后顺序。

## 6. 处置

恢复会话存储和只读权限。对异常状态按设备服务流程核验当前会话，避免直接覆盖设备状态或回退 epoch。

恢复后确认复核成功、重连分支正常且 session_read 不再增长。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
