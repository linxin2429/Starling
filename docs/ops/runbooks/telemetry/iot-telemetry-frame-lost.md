# Runbook：IotTelemetryFrameLost

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetryFrameLost` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | critical |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetryFrameLost
  expr: |
    sum by (reader) (
      increase(iot_telemetry_gaps_total[10m]) > 0
      or (iot_telemetry_gaps_total > 0 unless iot_telemetry_gaps_total offset 10m)
    ) > 0
  labels:
    severity: critical
    service: telemetry
  annotations:
    summary: "标准化日志缺少尚未处理的帧"
    description: "{{ $labels.reader }} 近 10 分钟确认丢失约 {{ $value | humanize }} 帧，相交窗口缺少数据，核对谁删除了日志"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-frame-lost.md"
```

## 2. 含义

读者要处理的帧已经不在标准化日志中，而它仍持有该分区，说明帧在处理之前被删除。读者登记缺口后从下一帧继续，不会停下。

正常裁剪只删除全部读者都处理完的帧，不会引起缺口。常见原因是有人手工清理或重建了流，或读者在仍有副本运行时被移出名单。

## 3. 影响

读者为 data-writer 时，丢失的帧覆盖的窗口不能完成，相关租户的周期聚合停在缺口之前。读者为 rule-eval 时，该分区全部租户的设备窗口从缺口之后重新计时，见 [IotRuleSourceGap](../rule/iot-rule-source-gap.md)。其他读者如果已经处理过这些帧，不受影响。设备已经收到确认，不会重发。

## 4. 严重级别与响应时限

critical。5 分钟内确认，目标 30 分钟内缓解，电话或 IM 通知。

## 5. 排查步骤

1. 从 Loki 取得丢失的分区和帧序号。日志消息为「标准化日志缺少尚未处理的帧，登记缺口」，字段 `partition`、`from`、`to`。

   ```logql
   {service_name=~"data-writer|rule-eval"} | json | level="ERROR" | partition != ""
   ```

2. 查看各读者的位置和日志首末序号，确认其他读者是否已经处理过。

   ```bash
   iotctl nats telemetry status
   ```

3. 在 NATS 审计与变更记录中查找同一时段的 `STREAM.PURGE`、`STREAM.DELETE`、`STREAM.MSG.DELETE` 和 `remove-reader` 操作。只有 `ingest-plan-maintainer` 的账号有清理权限。

## 6. 处置

1. 停止仍在清理日志的操作。权限被误用时先收回该账号的权限。
2. 不要重建流，也不要修改读者位置。流被重建时，其他分区会同时出现[停止前进](iot-telemetry-partition-stalled.md)。
3. 时序数据可以从其他渠道补写时，由数据服务按[上行完整性](../../../design/p3-ingest.md)核对缺口范围，不能手工消除缺口记录。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

缺口计数不再增长，后续窗口恢复完成。记录丢失的分区、帧序号、受影响的窗口和删除操作的来源。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
