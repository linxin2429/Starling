# Runbook：IotProcessorScriptRetryBufferLow

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorScriptRetryBufferLow` |
| 所属服务 | `processor` |
| 严重级别 | critical |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorScriptRetryBufferLow
  expr: |
    iot_mq_stream_buffer_seconds{stream="SCRIPT_RETRY"} < 600
    and on () stream:iot_mq_remaining_bytes:min{stream_name="SCRIPT_RETRY"} / stream:iot_mq_limit_bytes:max{stream_name="SCRIPT_RETRY"} < 0.45
  for: 1m
  labels:
    severity: critical
    service: processor
  annotations:
    summary: "脚本重试缓冲不足 10 分钟且可用容量低于 45%"
    description: "状态持续 1 分钟，估算剩余时长 {{ $value | humanizeDuration }}。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-script-retry-buffer-low.md"
```

## 2. 含义

脚本重试缓冲不足 10 分钟且可用容量低于 45%。

## 3. 影响

SCRIPT_RETRY 写满会停止 processor-uplink 拉取并影响全部租户。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_mq_stream_buffer_seconds{stream="SCRIPT_RETRY"}
```

```promql
stream:iot_mq_remaining_bytes:min{stream_name="SCRIPT_RETRY"} / stream:iot_mq_limit_bytes:max{stream_name="SCRIPT_RETRY"}
```

```promql
sum by (pool, reason) (rate(iot_processor_script_retry_total[5m]))
```

同时确认剩余比例与时长。定位平台故障转存的池、未恢复的脚本消费者和流增长速度。仅租户过载通常受半量上限保护。

## 6. 处置

优先恢复脚本池与重试消费者。按增长速度限流并在具备存储余量时扩容，禁止清空重试流或把失败消息提前确认。

恢复后确认两项缓冲指标回升、转存与消化速率反转，普通上行继续处理。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
