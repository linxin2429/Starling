# Runbook · IotDataEventsBufferLow

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `data`，数据服务值班组 |
| 严重级别 | warning |
| 值班组 | 数据服务及受影响的服务值班 |
| 看板 | [IoT 平台 / 数据服务](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 数据链路可用性 |
| 最后验证 | 2026-12-25，promtool 阈值、触发与恢复测试 |

## 1. 告警定义

```yaml
- alert: IotDataEventsBufferLow
  expr: iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+"} < 1800
  for: 2m
  labels:
    severity: warning
    service: data
  annotations:
    summary: "EVENTS 分区预计缓冲不足 30 分钟"
    description: "{{ $labels.stream }} 仅余 {{ $value | humanizeDuration }}，无法覆盖 TDengine 维护窗口，请优先恢复写入"
    runbook_url: "docs/ops/runbooks/data/iot-data-events-buffer-low.md"
```

## 2. 含义

任一 EVENTS 分区按最近 5 分钟入流速率计算的缓冲时长低于 30 分钟，持续 2 分钟。单分区倾斜也会触发。

## 3. 影响

写满后拒绝新事件，processor 暂停拉取，UPLINK 的压力向设备传递。超过 MaxAge 的事件无法补写。TRACE 丢弃最旧追踪记录，不计入设备事件补写完整性。

## 4. 严重级别与响应时限

立即确认并估计修复时间。预期修复时间超过剩余缓冲或已经拒写时，立即升级值班负责人。

## 5. 排查步骤

1. 在看板定位最小值、最高入流与积压。若同名消费者因熔断暂停，先恢复依赖。
2. 对告警中的流执行 `nats stream info <流名>`、`nats consumer report <流名>`，核对剩余字节、最老未消费记录和消费位置。
3. 将缓冲估计与最老未消费消息距 MaxAge 的剩余时间比较，取较小值作为处置窗口。消息都已消费时的平均大小按 1 KiB 估算，须用实际消息复核。

```promql
sort(iot_mq_stream_buffer_seconds)
topk(10, stream_consumer:iot_mq_backlog_messages:max)
max by (consumer) (iot_mq_consumer_paused)
```

## 6. 处置

1. 核对 TDengine 写入错误、product 回源和补偿写入通道是否熔断。未暂停时检查写入时延、慢分区和写入副本。
2. 若预计无法在剩余时间内恢复，核对三副本磁盘与账户配额，按所有分区的峰值合计调大 `events_max_bytes` 与 `stream_budget_bytes`，运行 `iotctl nats init` 后执行 `iotctl nats status`。禁止缩小存量流上限。
3. 接近 24 小时仍无法恢复时，先暂停发布与滚动重启，再由运维按变更流程临时延长 MaxAge。服务重启会因参数不符而失败，补写完成后须恢复原值并校验。

## 7. 升级路径

按[消息平台升级流程](../mq/README.md#响应与升级)通知存储与上下游服务值班。存在拒写、过期或丢弃风险时记录受影响的分区和时段。

## 8. 事后

在正常流量下复查缓冲、确认速率和最老消息时间。核对设备每分钟的事件数与持久化记录，记录缺口并持续观察 30 分钟。入流为零造成的无穷大估值不作为恢复凭据。

## 9. 相关链接

[容量设计](../../../design/jetstream.md) · [数据服务故障处置](../../../design/data.md) · [部署与升级](../../iotctl.md#7-nats-jetstream-初始化)
