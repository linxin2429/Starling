# Runbook：IotTelemetryCommitConflicts

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetryCommitConflicts` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | warning |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 上行处理在 1 秒内完成的比例 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetryCommitConflicts
  expr: |
    sum by (partition) (increase(iot_telemetry_commit_conflicts_total[5m])) >= 3
  for: 10m
  labels:
    severity: warning
    service: telemetry
  annotations:
    summary: "标准化日志提交冲突持续出现"
    description: "分区 {{ $labels.partition }} 近 5 分钟冲突 {{ $value | humanize }} 次，已持续 10 分钟，归属反复切换"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-commit-conflicts.md"
```

## 2. 含义

processor 写入标准化日志时要求末尾序号与自己读到的一致，不一致就是冲突。冲突的一方会重新读取末帧再继续，不会写入重复的结果。交接分区时可能出现一两次，持续出现说明多个副本都认为自己持有该分区。

## 3. 影响

结果仍然正确，但同一段数据被重复计算，处理时延和 CPU 上升。

## 4. 严重级别与响应时限

warning。30 分钟内确认，目标 4 小时内缓解，值班 IM 通知。

## 5. 排查步骤

1. 核对每个分区的持有者数量。持续大于 1 即为重复持有。

   ```promql
   sum by (partition) (iot_telemetry_partition_held{reader="processor"})
   sum by (partition) (increase(iot_telemetry_commit_conflicts_total[5m]))
   ```

2. 核对 processor 是否频繁重启、CPU 被限流或与 NATS 断连。归属靠每秒心跳维持，10 秒没有心跳时由其他副本接管，原持有者恢复后会短暂重复处理。
3. 核对是否有其他进程写入 `iot.telstd.*`。只有 processor 的账号有权限。

## 6. 处置

1. 处理重启、限流或网络问题，归属稳定后冲突自动消失。
2. 发现陌生的写入方时，立即收回它的权限，并核对标准化日志的内容。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

连续 30 分钟没有新的冲突，每个分区只有一个持有者。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
