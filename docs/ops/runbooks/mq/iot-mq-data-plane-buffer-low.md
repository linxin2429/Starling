# Runbook · IotMqDataPlaneBufferLow

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `mq`，消息平台值班组 |
| 严重级别 | warning |
| 值班组 | 消息平台及受影响的服务值班 |
| 看板 | [IoT 平台 / 消息平台](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 数据链路可用性 |
| 最后验证 | 2026-12-25，promtool 阈值、触发与恢复测试 |

## 1. 告警定义

```yaml
- alert: IotMqDataPlaneBufferLow
  expr: |
    iot_mq_stream_buffer_seconds{stream=~"UPLINK_[0-9]+"} < 900
    or iot_mq_stream_buffer_seconds{stream=~"TIMERS|TRACE_[0-9]+"} < 600
  for: 2m
  labels:
    severity: warning
    service: mq
  annotations:
    summary: "数据面流预计缓冲低于安全窗口"
    description: "{{ $labels.stream }} 仅余 {{ $value | humanizeDuration }}，上行需要 15 分钟，追踪和定时器需要 10 分钟"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-data-plane-buffer-low.md"
```

## 2. 含义

UPLINK 有效缓冲不足 15 分钟，或 TRACE、TIMERS 不足 10 分钟，持续 2 分钟。估算依据为最近 5 分钟的平均入流。

## 3. 影响

UPLINK 写满时设备收到负面确认或断开。TIMERS 写满时到期投递推迟，原定时器保留在 scheduler 数据库。TRACE 写满会淘汰最早的追踪，主链路继续运行。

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

1. UPLINK 先核对 processor 停顿、EVENTS 剩余容量及脚本池重试。依赖恢复后按分区确认积压下降。
2. TIMERS 先确认 command 与 processor 的对应消费者和 scheduler 的待投递记录。保留定时器并恢复投递，禁止手工制造到期事件。
3. TRACE 恢复 data-writer 追踪消费，核对最早可查时间并记录缺口。避免让追踪补写挤占上行资源。
4. 修复窗口不足时按峰值提高对应流族的单分区上限和总预算。先核对磁盘与副本，再执行初始化和状态检查。禁止清空消息。

## 7. 升级路径

按[消息平台升级流程](../mq/README.md#响应与升级)通知存储与上下游服务值班。存在拒写、过期或丢弃风险时记录受影响的分区和时段。

## 8. 事后

在正常流量下复查缓冲、确认速率和最老消息时间。核对设备每分钟的事件数与持久化记录，记录缺口并持续观察 30 分钟。入流为零造成的无穷大估值不作为恢复凭据。

## 9. 相关链接

[容量设计](../../../design/jetstream.md) · [数据服务故障处置](../../../design/data.md) · [部署与升级](../../iotctl.md#7-nats-jetstream-初始化)
