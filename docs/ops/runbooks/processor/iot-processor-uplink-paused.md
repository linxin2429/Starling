# Runbook：IotProcessorUplinkPaused

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorUplinkPaused` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorUplinkPaused
  expr: |
    max(iot_mq_consumer_paused{consumer="processor-uplink"}) == 1
    or max(
      (iot_mq_consumer_paused{consumer=~"processor-script-.+|processor-timer"} == 1)
        and on (instance) (iot_processor_circuit_open{dependency="events"} == 1)
    )
  for: 1m
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "上行或受 EVENTS 影响的消费者暂停拉取"
    description: "消费者暂停标志为 {{ $value }}，已持续至少 1 分钟。检查流剩余容量和 product 熔断。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-uplink-paused.md"
```

## 2. 含义

上行或受 EVENTS 影响的消费者暂停拉取。

## 3. 影响

消费停顿会向 UPLINK 传导，最终阻塞新连接与上行。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_mq_consumer_paused{consumer=~"processor-uplink|processor-script-.+|processor-timer"}
```

```promql
iot_processor_circuit_open
```

```promql
iot_processor_product_circuit_open
```

```promql
iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+|SCRIPT_RETRY"}
```

核对同一实例暂停和熔断原因。若 EVENTS 写满，先查 data 写入和 TDengine 存储，再查脚本转存缓冲和 product。

## 6. 处置

恢复阻塞的存储与消费者，等待主动探测恢复拉取。容量不足时先扩容再渐进恢复流量，禁止跳过 PubAck 或强制确认。

恢复后核对所有应恢复的 durable 已恢复拉取，观察积压下降。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
