# Runbook：IotTelemetryPartitionStalled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetryPartitionStalled` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | critical |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetryPartitionStalled
  expr: |
    max by (reader, partition) (iot_telemetry_partition_stalled) == 1
  for: 2m
  labels:
    severity: critical
    service: telemetry
  annotations:
    summary: "遥测日志分区停止前进"
    description: "{{ $labels.reader }} 的分区 {{ $labels.partition }} 连续 2 分钟原地等待，停止标志为 {{ $value }}。区分依赖故障与日志身份矛盾"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-partition-stalled.md"
```

## 2. 含义

持有分区的副本连续 2 分钟原地等待，位置没有推进。分为两类：

- **依赖故障**：TDengine、PostgreSQL、Valkey、NATS 或 product 不可用。恢复后自动继续，不丢数据。
- **日志身份矛盾**：流被重建、末尾序号小于已保存的位置，或帧的来源区间不接续。不会自动恢复，防止漏算或重复计算。

## 3. 影响

该分区的数据不再前进，日志只增不减。processor 停止时影响全部读者，读者停止时只影响它自己的结果。

## 4. 严重级别与响应时限

critical。5 分钟内确认，目标 30 分钟内缓解，电话或 IM 通知。

## 5. 排查步骤

1. 从日志区分两类原因。含「日志身份或末帧丢失」「原始日志缺少尚未处理的帧」「来源代不符」的是身份矛盾，含「原地等待」的是依赖故障。

   ```logql
   {service_name=~"processor|data-writer|rule-eval"} | json | partition != "" | level=~"WARN|ERROR"
   ```

2. 对照同一时段的依赖告警，例如[写入熔断](../data/iot-data-writer-circuit-open.md)、[产品配置熔断](../processor/iot-processor-product-circuit-open.md)。
3. 查看剩余缓冲，它决定还有多少处置时间。

   ```promql
   min by (stream) (iot_mq_stream_buffer_seconds{stream=~"TELEMETRY(_RAW)?_[0-9]+"})
   ```

4. 身份矛盾时核对流的创建时间和首末序号。

   ```bash
   iotctl nats telemetry status
   ```

## 6. 处置

- **依赖故障**：恢复依赖即可，不要重启副本，也不要修改位置。缓冲不足时按[缓冲不足](iot-telemetry-buffer-low.md)处理。
- **产品服务正常，只有个别产品读取失败**：processor 会等待 10 分钟，之后隔离该产品的上报并继续。被隔离的上报不参与规则判断，这些设备的窗口规则要重新计时，须尽量在此之前修复产品数据，或先关闭该分区的开关。日志“产品回源不可用”中有产品标识。
- **只有 rule-eval 的一个分区停止，依赖都正常，日志反复出现超时**：可能是某条规则单次求值超过 10 s，它按依赖故障处理，不会自动跳过。从 `iot_rule` 库的慢查询找到对应的规则，与租户确认后停用，分区随即继续。
- **身份矛盾**：立即[关闭开关](../../telemetry-log.md#3-关闭)，保留现有的流和数据库记录，按[更换来源代](../../telemetry-log.md#5-更换来源代)处理。禁止重建同名的流来消除告警。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

停止标志回到 0，落后的帧数持续下降。身份矛盾须记录流的原创建时间、最后可信位置和缺口范围。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
