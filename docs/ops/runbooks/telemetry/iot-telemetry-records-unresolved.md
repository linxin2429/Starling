# Runbook：IotTelemetryRecordsUnresolved

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetryRecordsUnresolved` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | warning |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetryRecordsUnresolved
  expr: |
    max by (reader) (iot_telemetry_open_oldest_seconds) > 600
  for: 1m
  labels:
    severity: warning
    service: telemetry
  annotations:
    summary: "转存的遥测记录超过 10 分钟没有结论"
    description: "{{ $labels.reader }} 最早一条未决已等待 {{ $value | humanizeDuration }}，它覆盖的窗口不能完成"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-records-unresolved.md"
```

## 2. 含义

data-writer 的个别记录写入失败后转入重试流 `TELEMETRY_RETRY`，在得到成功或放弃的结论之前称为未决。最早一条已超过 10 分钟。正常情况下最多重试 8 次，用尽后转入死信并得到结论。rule-eval 把失败的记录留在内存中重试，不产生未决，它的问题表现为[落后](iot-telemetry-reader-lag-high.md)或[停止前进](iot-telemetry-partition-stalled.md)。

## 3. 影响

只影响涉及的租户：覆盖该记录的窗口不能完成。同一帧中的其他记录已正常处理。

## 4. 严重级别与响应时限

warning。30 分钟内确认，目标 4 小时内缓解，值班 IM 通知。

## 5. 排查步骤

1. 查看未决数量和重试流的消费情况。

   ```promql
   max by (reader) (iot_telemetry_open_records)
   stream_consumer:iot_mq_backlog_messages:max{stream_name="TELEMETRY_RETRY"}
   sum by (reader) (rate(iot_telemetry_diverted_total[5m]))
   ```

2. 核对对应的重试消费者 `<读者>-retry` 是否有副本拉取，以及已投递未确认的条数。依赖整体故障时消费者不会暂停，而是归还次数并延迟重投，因此次数不会用尽，未决会持续到依赖恢复。此时 [IotMqConsumerNoAck](../mq/iot-mq-consumer-no-ack.md) 也可能触发，两者按同一个依赖故障处理。

   ```bash
   nats consumer info TELEMETRY_RETRY data-writer-tdengine-retry
   ```

3. 从日志取得失败原因，日志中只有分区、帧序号和原因，不含设备与报文。

## 6. 处置

1. 消费者没有副本时恢复对应服务。日志显示依赖不可用时，恢复 TDengine、Valkey 或 PostgreSQL，重试随后自动继续。
2. 数据库中有未决而重试流为空时，说明重试消息丢失。服务每隔一段时间核对一次，发现后登记缺口并得到结论，不要手工删除未决记录。
3. 同一原因大量转存时，按失败原因处理，例如物模型变更或 TDengine 表结构冲突。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

未决数回到 0，相关窗口恢复完成。已进入死信的记录按[死信](../mq/iot-mq-dlq-messages.md)逐条核对后重放。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
