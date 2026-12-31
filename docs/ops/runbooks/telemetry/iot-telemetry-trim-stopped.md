# Runbook：IotTelemetryTrimStopped

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetryTrimStopped` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | critical |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetryTrimStopped
  expr: |
    time() - max(iot_telemetry_last_trim_timestamp_seconds) > 300
    and on () max(stream:iot_mq_last_sequence:max{stream_name=~"TELEMETRY(_RAW)?_[0-9]+"}) > 0
  for: 1m
  labels:
    severity: critical
    service: telemetry
  annotations:
    summary: "遥测日志裁剪停止"
    description: "距最近一次完整裁剪已 {{ $value | humanizeDuration }}，日志只增不减，写满后设备收不到确认"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-trim-stopped.md"
```

## 2. 含义

已有数据写入日志，但超过 5 分钟没有完成一次裁剪检查。一次检查覆盖全部分区，任何一个分区核对失败，这一次都不算完成。

`description` 中的时长为数万天时，表示没有任何进程完成过裁剪，通常是 data-writer 没有运行。

## 3. 影响

数据不会丢失。日志只增不减，按写入速率逐渐写满，写满后设备收不到确认。

## 4. 严重级别与响应时限

critical。5 分钟内确认，目标 30 分钟内缓解，电话或 IM 通知。

## 5. 排查步骤

1. 裁剪由 data-writer 中持有 leader 租约 `telemetry-trim.data` 的副本每 2 秒执行一次，清理使用独立的 NATS 身份 `ingest-plan-maintainer`。核对副本是否运行、租约是否有人持有，以及「裁剪遥测日志失败」的日志。

   ```promql
   up{service="data-writer"}
   max by (service, instance) (iot_telemetry_last_trim_timestamp_seconds)
   sum(iot_leader_is_leader{election="telemetry-trim.data"})
   ```

2. 按错误区分原因。
   - 「缺少分区的位置」「读者名单为空」：登记没有完成，或 KV 记录丢失。
   - 「读者位置超过末尾」「来源位置超过末尾」：流被重建。
   - 权限错误：账号缺少 `STREAM.PURGE` 或 KV 读取权限。
3. 查看剩余缓冲，确定处置时限。

## 6. 处置

1. 恢复 data-writer 的副本。裁剪没有自己的状态，可以直接重启。
2. 登记没有完成时重新执行 `iotctl nats telemetry register --execute`，它会补上缺少的初始位置。
3. 流被重建时按[更换来源代](../../telemetry-log.md#5-更换来源代)处理，不能手工修改位置。
4. 缓冲将耗尽时[关闭开关](../../telemetry-log.md#3-关闭)。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

裁剪时间恢复更新，日志占用比例下降。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
