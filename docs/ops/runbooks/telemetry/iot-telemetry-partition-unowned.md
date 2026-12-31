# Runbook：IotTelemetryPartitionUnowned

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetryPartitionUnowned` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | critical |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetryPartitionUnowned
  expr: |
    reader_partition:iot_telemetry_written_frames:max
    unless on (reader, partition) (max by (reader, partition) (iot_telemetry_partition_held) == 1)
  for: 30s
  labels:
    severity: critical
    service: telemetry
  annotations:
    summary: "遥测日志分区没有副本处理"
    description: "{{ $labels.reader }} 的分区 {{ $labels.partition }} 连续 30 秒无人持有，日志已写入 {{ $value | humanize }} 帧"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-partition-unowned.md"
```

## 2. 含义

该分区已写入过数据，但没有任何副本处理。`processor` 处理原始日志，三个读者处理标准化日志，告警中的 `reader` 区分是哪一方。

副本异常退出后，其他副本在 10 秒内接管，正常重启会提前让出，因此 30 秒仍无人持有就不是交接。

## 3. 影响

- `processor` 缺失时，该分区的上报停在原始日志，没有事件，设备仍能收到确认，直到日志写满。
- 某个读者缺失时，只影响它的结果：时序写入、最新值或规则。日志停止裁剪。

## 4. 严重级别与响应时限

critical。5 分钟内确认，目标 30 分钟内缓解，电话或 IM 通知。

## 5. 排查步骤

1. 核对对应服务的副本与就绪状态。

   ```promql
   sum by (reader, partition) (iot_telemetry_partition_held)
   up{service=~"processor|data-writer|rule-eval"}
   min by (service) (iot_app_ready{service=~"processor|data-writer|rule-eval"})
   ```

2. 副本在运行时查看认领失败的原因，日志消息为「分配遥测分区失败」或「认领分区」。processor 的归属保存在 KV `iot_telemetry`，读者的归属保存在各自的 PostgreSQL。
3. 核对服务的 `TELEMETRY__ENABLED` 是否为 `true`。滚动更新误关后，该服务不再处理日志。

## 6. 处置

1. 恢复对应服务的副本。副本数为 0 时先恢复到 2 个以上。
2. 依赖故障时先恢复 PostgreSQL 或 NATS，副本会自动认领，不必重启。
3. 预计不能在剩余缓冲耗尽前恢复 processor 时，[关闭开关](../../telemetry-log.md#3-关闭)，新上报回到 UPLINK。已写入日志的数据等恢复后继续处理。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

每个分区都恰好有一个副本持有，落后的帧数回到 0。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
