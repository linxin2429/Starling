# Runbook：IotDataOutboxQuarantined

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataOutboxQuarantined` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataOutboxQuarantined
  expr: |
    max(iot_mq_outbox_dead_records{svc="data"}) > 0
  labels:
    severity: warning
    service: data
  annotations:
    summary: "data 的 outbox 存在隔离记录"
    description: "隔离 {{ $value | humanize }} 条，修复失败原因后逐条核对再放回。"
    runbook_url: "docs/ops/runbooks/data/iot-data-outbox-quarantined.md"
```

## 2. 含义

data 的 outbox 存在隔离记录。

## 3. 影响

审计或任务步骤可能停止发布。批量重放一小时没有推进会失败，过期步骤放回后不再执行，需核对原任务并按剩余范围重新创建。 隔离记录停止自动重试。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_mq_outbox_dead_records{svc="data"}
```

```promql
iot_mq_outbox_lag_seconds{svc="data"}
```

从受控日志找到被隔离记录的租户、消息标识、目的 subject 和最后一个错误。核对 data-writer 到 audit.data.> 与 task.data.> 的通道 的 subject 权限、载荷大小及事件兼容性。按工单中确认的标识预览，核对摘要与重试次数。

```bash
iotctl outbox requeue --service data --tenant-id "$tenant_id" --id "$mid"
```

## 6. 处置

先修复目标流、权限或生产事件的兼容性问题。确认消费端可按原消息标识幂等处理，按授权以实名操作，保留原消息标识。禁止直接修改数据库状态。

```bash
iotctl outbox requeue --service data --tenant-id "$tenant_id" --id "$mid" --execute --operator "$operator"
```

恢复后逐条确认隔离计数下降、消息获得发布确认且未再次隔离。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
