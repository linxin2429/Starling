# 遥测日志值班手册

遥测日志是常规属性和事件上报的成帧链路，标准部署默认启用。首次引导后，connector 把上报写入原始日志，processor 写入标准化日志，三个读者分别写入时序、更新最新值和执行规则。结构见[设计](../../../design/telemetry-log.md)。

从看板 [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry) 开始，规则见 [telemetry.rules.yaml](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)。

| 告警 | 级别 | 先做什么 |
|---|---|---|
| [IotTelemetryPartitionUnowned](iot-telemetry-partition-unowned.md) | critical | 恢复对应服务的副本 |
| [IotTelemetryPartitionStalled](iot-telemetry-partition-stalled.md) | critical | 区分依赖故障和日志身份矛盾 |
| [IotTelemetryFrameLost](iot-telemetry-frame-lost.md) | critical | 查明谁删除了日志，停止该操作 |
| [IotTelemetryTrimStopped](iot-telemetry-trim-stopped.md) | critical | 核对剩余缓冲，恢复 data-writer |
| [IotTelemetryBufferLow](iot-telemetry-buffer-low.md) | warning | 找出最慢的一方，必要时关闭开关 |
| [IotTelemetryReaderLagHigh](iot-telemetry-reader-lag-high.md) | warning | 增加副本，处理写入变慢 |
| [IotTelemetryRecordsUnresolved](iot-telemetry-records-unresolved.md) | warning | 核对重试消费者和失败原因 |
| [IotTelemetryCommitConflicts](iot-telemetry-commit-conflicts.md) | warning | 核对 processor 是否反复重启或断连 |
| [IotTelemetrySwitchStale](iot-telemetry-switch-stale.md) | warning | 恢复 KV 或节点连接，此前关闭不生效 |

重试流写满、缺少重试消费者或流缺失由[消息总线告警](../mq/README.md)覆盖，死信由[通用死信告警](../mq/iot-mq-dlq-messages.md)覆盖。处理时延和落库时延与原链路共用同一组时延目标，见 [processor](../processor/iot-processor-latency-budget-burn.md) 和 [data](../data/iot-data-write-latency-budget-burn.md) 的预算告警。

## 判断顺序

```mermaid
flowchart TD
  A["收到告警"] --> B["iotctl nats telemetry status"]
  B --> C{"来源代不符、流被重建<br/>或帧缺失？"}
  C -->|是| D["关闭开关，保留现场<br/>更换来源代"]
  C -->|否| E{"缓冲先于恢复时间耗尽？"}
  E -->|是| F["关闭开关<br/>剩余数据继续处理"]
  E -->|否| G["恢复依赖或副本<br/>位置自动追上"]
```

关闭开关不需要任何前提，也不丢数据，是最先考虑的止损手段。关闭前先核对没有 [IotTelemetrySwitchStale](iot-telemetry-switch-stale.md)，否则部分节点不会响应。步骤见[切换与回退](../../telemetry-log.md)。

## 禁止的操作

- 手工清理、删除或重建 `TELEMETRY_*` 流和 KV `iot_telemetry`。清理未处理的帧会造成缺口，重建后全部服务都会停止处理。
- 修改 KV 或数据库中的位置。位置偏大会使未处理的帧被裁剪。
- 某个读者还有副本运行时，把它移出名单。
- 为了停用而把服务的 `telemetry.enabled` 改为 `false`。登记之后 data-writer 会拒绝启动，rule-eval 不会就绪，日志中剩余的数据无人处理。停用只关闭开关。

## 升级

- warning 在 30 分钟内确认，4 小时内缓解。
- critical 在 5 分钟内确认。15 分钟未缓解通知数据面负责人，30 分钟未缓解升级架构组。
- 设备收不到确认、出现缺口或来源身份矛盾时，不论级别都按 critical 处理。
