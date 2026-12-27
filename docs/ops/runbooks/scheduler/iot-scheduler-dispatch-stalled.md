# Runbook：IotSchedulerDispatchStalled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerDispatchStalled` |
| 所属服务 | `scheduler` |
| 严重级别 | critical |
| 负责人 | 数据面 scheduler |
| 值班组 | 数据面 scheduler |
| 看板 | 定时器 scheduler（`iot-scheduler`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotSchedulerDispatchStalled
  expr: |
    max(iot_scheduler_dispatch_lag_seconds) > 30
  for: 1m
  labels:
    severity: critical
    service: scheduler
  annotations:
    summary: "定时器投递水位落后超过 30 秒"
    description: "最坏分片投递落后 {{ $value | humanizeDuration }}，已持续 1 分钟。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-dispatch-stalled.md"
```

## 2. 含义

定时器投递水位落后超过 30 秒。

## 3. 影响

至少一个分片的到期事件未及时交给 TIMERS，指令重试和离线状态可能延后。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-scheduler` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_scheduler_dispatch_lag_seconds
```

```promql
sum by (result) (rate(iot_scheduler_fires_total[5m]))
```

```promql
iot_mq_stream_buffer_seconds{stream="TIMERS"}
```

按滞后最高的实例查分片日志和 scheduler.dispatch，区分平台账号读写失败、发布被拒和发布后标记失败。核对 TIMERS 容量及两个消费端的积压。

## 6. 处置

恢复平台账号与 PG 连通性。若 TIMERS 拒绝写入，先恢复停顿的消费者或按容量计划扩容，禁止清空流或手工前推水位。标记错误修复后允许重复投递进入幂等路径。

恢复后核对所有持有者滞后回到秒级、失败计数停止增长且下游追平。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml) · [服务设计](../../../design/scheduler.md) · [可观测性规范](../../../standards/observability.md)
