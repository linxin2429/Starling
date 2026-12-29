# Runbook · IotDataLogWriteFailed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataLogWriteFailed` |
| 所属服务 | `data`，data-writer |
| 严重级别 | warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | 无单独 SLO |
| 最后验证 | 2026-12-29，promtool 合成序列，未在生产演练 |

## 1. 告警定义

```yaml
- alert: IotDataLogWriteFailed
  expr: |
    sum by (type) (increase(iot_data_writer_unproven_failures_total[10m])) > 0
  labels:
    severity: warning
    service: data
  annotations:
    summary: "设备日志、归档或请求处理失败"
    description: "过去 10 分钟 {{ $labels.type }} 永久失败新增 {{ $value | humanize }} 次。核对死信和生产者版本。"
    runbook_url: "docs/ops/runbooks/data/iot-data-log-write-failed.md"
```

## 2. 含义

`data-writer-tdengine` 识别到设备归档或请求，校验或写入遇到永久错误。按投递计数，重复投递可重复计数。

## 3. 影响

对应设备的日志或归档可能缺行。设备请求由业务属主应答。连续前缀可以推进，不能据此认定日志写入成功。接收时已过期的普通数据点另行计量。

## 4. 严重级别与响应时限

平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

1. 按告警类型核对发布与积压时间。检查对应来源，`log`、`req` 来自 processor，`job` 来自 command，`ota` 来自 ota。
2. 查看该 durable 的死信时间、分区、错误类别和脱敏摘要。核对 ce-type、事件版本、租户和分区。禁止把报文、签名或证书请求粘贴到工单。
3. 若写入失败，核对该档位的超级表、列宽、schema leader 及 TDengine 健康状态。若同时出现来源缺口，另查 [IotDataCheckpointStalled](iot-data-checkpoint-stalled.md)。

```promql
sum by (result) (increase(iot_data_writer_messages_total{consumer="data-writer-tdengine"}[10m]))
```

```logql
{service_name=~"data(-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

停止异常发布，先恢复能读取事件的 writer 和存储结构。仅对原流、原始头和载荷验证通过的日志、任务尝试或 OTA 记录发起受审计重放，抽查对应设备和接收时间所在库。载荷损坏时保留隔离记录并联系生产者。请求不能从该 writer 重放，交由业务属主核实。

## 7. 升级路径

发现跨租户或敏感字段暴露立即按安全事件升级。持续新增或 4 小时未缓解时通知时序数据与相应生产者负责人。

## 8. 事后

确认 10 分钟内计数不再增长，再观察 30 分钟。记录受影响的类型、时间范围、核对行数与未恢复项。不得手工移动原流检查点。

## 9. 相关链接

[服务值班入口](README.md) · [数据面](../../../design/p4-dataplane.md#84-死信) · [实际规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml)
