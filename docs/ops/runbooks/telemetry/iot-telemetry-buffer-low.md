# Runbook：IotTelemetryBufferLow

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetryBufferLow` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | warning |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetryBufferLow
  expr: |
    iot_mq_stream_buffer_seconds{stream=~"TELEMETRY_[0-9]+"} < 1800
    or iot_mq_stream_buffer_seconds{stream=~"TELEMETRY_RAW_[0-9]+"} < 600
  for: 2m
  labels:
    severity: warning
    service: telemetry
  annotations:
    summary: "遥测日志预计缓冲低于安全窗口"
    description: "{{ $labels.stream }} 仅余 {{ $value | humanizeDuration }}，标准化日志需要 30 分钟，原始日志需要 10 分钟，写满后设备收不到确认"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-buffer-low.md"
```

## 2. 含义

按近 5 分钟的写入速率，日志剩余的容量不足以覆盖预定的停机时间。标准化日志要求 30 分钟，原始日志要求 10 分钟。

两级日志没有时间上限，只裁剪已处理完的帧，写满后拒绝新帧，不会删除未处理的数据。

## 3. 影响

- 标准化日志写满后，processor 停在该分区，原始日志随后开始增长。
- 原始日志写满后，connector 不再确认该分区的上报，设备重发，现场表现为上报失败。

## 4. 严重级别与响应时限

warning。30 分钟内确认，目标 4 小时内缓解，值班 IM 通知。

## 5. 排查步骤

1. 确认是哪一级日志，以及是裁剪停止、某一方落后还是流量上升。

   ```promql
   min by (stream) (iot_mq_stream_buffer_seconds{stream=~"TELEMETRY(_RAW)?_[0-9]+"})
   time() - max(iot_telemetry_last_trim_timestamp_seconds > 0)
   sum by (reader) (max by (reader, partition) (iot_telemetry_reader_lag_frames))
   rate(stream:iot_mq_ingress_bytes:rate5m{stream_name=~"TELEMETRY_RAW_[0-9]+"}[5m])
   ```

2. 用 `iotctl nats telemetry status` 找出位置最靠后的一方。标准化日志由最慢的读者决定保留量，原始日志由 processor 决定。

## 6. 处置

1. 裁剪停止时按[裁剪停止](iot-telemetry-trim-stopped.md)处理，一方停止或落后时先恢复它。
2. 预计缓冲先于恢复时间耗尽时，[关闭开关](../../telemetry-log.md#3-关闭)。新上报回到 UPLINK，原始日志停止增长。
3. 磁盘有余量时，可以按[容量](../../../design/jetstream.md)增大 `telemetry.raw_max_bytes` 或 `telemetry.log_max_bytes`，同步核对总预算后重新执行 `iotctl nats init`。只能增大。
4. 禁止手工清理日志。清理未处理的帧会造成[缺口](iot-telemetry-frame-lost.md)。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

缓冲时长回到阈值以上并保持 30 分钟，已处理的帧被正常裁剪。流量长期增长时修订容量规划。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
