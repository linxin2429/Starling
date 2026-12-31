# Runbook：IotTelemetrySwitchStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotTelemetrySwitchStale` |
| 所属服务 | 遥测日志，涉及 connector、processor、data-writer、rule-eval |
| 严重级别 | warning |
| 负责人 | 数据面负责人 |
| 值班组 | 数据面值班 |
| 看板 | [IoT 平台 / 遥测日志](http://127.0.0.1:3000/d/iot-telemetry)，UID `iot-telemetry` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-31，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotTelemetrySwitchStale
  expr: |
    count(iot_connector_telemetry_switch_age_seconds > 60) > 0
  for: 1m
  labels:
    severity: warning
    service: telemetry
  annotations:
    summary: "接入节点读不到遥测日志开关"
    description: "{{ $value }} 个 connector 节点超过 1 分钟没有读到开关，仍按上次的结果接入，此时关闭开关对它们不生效"
    runbook_url: "docs/ops/runbooks/telemetry/iot-telemetry-switch-stale.md"
```

## 2. 含义

connector 每 2 秒从 KV `iot_telemetry` 读取一次开关。读取失败时沿用上次的结果，避免 KV 切换主节点时流量来回变化。告警中的数值是超过 1 分钟没有读到的节点数。

## 3. 影响

现有上报不受影响。这些节点不会响应开关变化：此时执行关闭，它们仍会继续写入遥测日志。

## 4. 严重级别与响应时限

warning。30 分钟内确认，目标 4 小时内缓解，值班 IM 通知。

## 5. 排查步骤

1. 找出受影响的节点，区分个别节点和全部节点。

   ```promql
   iot_connector_telemetry_switch_age_seconds > 60
   max by (service, instance) (iot_mq_connected{service="connector"})
   ```

2. 全部节点都读不到时，核对 KV 流 `KV_iot_telemetry` 是否存在主节点。

   ```bash
   nats stream info KV_iot_telemetry
   ```

3. 个别节点读不到时，查看它的日志和 NATS 连接，核对账号是否有 `$JS.API.STREAM.MSG.GET.KV_iot_telemetry` 权限。

## 6. 处置

1. 恢复 KV 流的仲裁或节点的 NATS 连接。
2. 需要立即关闭而节点仍读不到时，逐个重启这些节点。启动后没有读到过开关的节点默认走 UPLINK。
3. 恢复之前不要更换来源代，也不要停用遥测日志。

## 7. 升级路径

按[值班入口](README.md#升级)升级。出现缺口、日志身份矛盾或设备收不到确认时，立即通知数据面负责人。

## 8. 事后

全部节点的读取间隔回到 0，已打开的分区数在各节点一致。

## 9. 相关链接

[值班入口](README.md) · [切换与回退](../../telemetry-log.md) · [设计](../../../design/telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/telemetry.rules.yaml)
