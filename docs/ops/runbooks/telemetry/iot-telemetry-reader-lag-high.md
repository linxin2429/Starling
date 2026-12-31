# Runbook：IotTelemetryReaderLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetryReaderLagHigh` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | warning |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 事件发布到落库在 1 秒内完成的比例 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetryReaderLagHigh
  expr: |
    max by (reader, partition) (iot_telemetry_reader_lag_seconds) > 60
  for: 5m
  labels:
    severity: warning
    service: telemetry
  annotations:
    summary: "读者落后遥测日志超过 1 分钟"
    description: "{{ $labels.reader }} 的分区 {{ $labels.partition }} 正在处理 {{ $value | humanizeDuration }} 前写入的帧，已持续 5 分钟"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-reader-lag-high.md"
```

## 2. 含义

读者最早一帧没有处理完的数据是 1 分钟以前写入的，已持续 5 分钟。rule-eval 等待重试的记录也算没有处理完。没有积压时该值为 0。读者或处理器没有运行时也不会上升，由[无人持有](iot-telemetry-partition-unowned.md)告警发现。依赖故障引起的完全停止由[停止前进](iot-telemetry-partition-stalled.md)告警。

## 3. 影响

对应结果推迟：时序数据查询不到最新的点、最新值变旧，或规则和告警触发变晚。标准化日志按最慢的读者裁剪，持续落后会耗尽缓冲。

## 4. 严重级别与响应时限

warning。30 分钟内确认，目标 4 小时内缓解，值班 IM 通知。

## 5. 排查步骤

1. 比较各分区，区分整体变慢和个别分区倾斜。

   ```promql
   max by (reader, partition) (iot_telemetry_reader_lag_seconds)
   sum by (reader) (max by (reader, partition) (iot_telemetry_reader_lag_frames))
   sum by (writer) (rate(iot_telemetry_frame_records_sum[5m]))
   ```

2. 按读者查看它的写入耗时。时序写入看 [data 看板](http://127.0.0.1:3000/d/iot-data)，规则看[规则看板](http://127.0.0.1:3000/d/iot-rule)。
3. 核对副本数与分区分配。副本数超过分区数时不再加快。

## 6. 处置

1. 副本数少于分区数时增加副本。启用 KEDA 时核对 Prometheus 触发器是否正常取到落后量。
2. 单个分区倾斜时，查找上报突增的产品，按配额限流。
3. 写入耗时上升时先处理 TDengine、Valkey 或 PostgreSQL。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

落后的时长回到 0 附近并保持 30 分钟。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
