# Runbook · IotDeviceOutboxQuarantined

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | warning |
| 路由 | 平台值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，隔离后恢复在独立 PostgreSQL 和 JetStream 实测通过，未演练生产告警 |

## 1. 告警定义

```promql
# warning
max(iot_mq_outbox_dead_records{svc="device"}) > 0
```

## 2. 含义

待发布事件已进入隔离区。

## 3. 影响

相关设备变更、吊销、审计或任务步骤可能永远无法送达。普通积压回落也不能代表已恢复。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
max(iot_mq_outbox_dead_records{svc="device"})
```

使用下方只读查询核对主题、记录编号和大小。按编号查脱敏失败原因，重点检查载荷超限和 subject 授权。吊销记录按紧急事件升级。

使用 `device_ro` 只读账号连接 `iot_device`，psql 通过 `-v tenant_id="$tenant_id"` 传入已获授权的租户，不选取载荷或错误原文。

```sql
SELECT id, subject, attempts, created_at, dead_at, octet_length(payload) AS bytes
FROM mq_outbox
WHERE tenant_id = :'tenant_id'::uuid AND published_at IS NULL AND dead_at IS NOT NULL
ORDER BY dead_at, id LIMIT 100;
```

## 6. 处置

1. 保留隔离行，暂停同类错误写入。先处理吊销与审计。禁止导出原始载荷或手工发布伪造事件。
2. 修复根因后按 [iotctl 手册第 14 节](../../iotctl.md#14-恢复已隔离的-outbox-事件) 配置 `device_app` 到 `iot_device` 的专用连接和口令文件。先用获授权的租户和事件 ID 预览。

   ```bash
   iotctl outbox requeue --service device --tenant-id "$tenant_id" --id "$mid"
   ```

3. 核对 `matched`、原 mid 和隔离时间，确认处置范围后执行。留存作业身份、操作人和结果 JSON。核对 `published_at` 与下游按原 mid 处理的结果，不手工修改或删除隔离记录。

   ```bash
   iotctl outbox requeue --service device --tenant-id "$tenant_id" --id "$mid" --execute --operator "$operator"
   ```

4. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

记录已发布且下游按原 ID 幂等处理。隔离数量为零，未再次出现相同错误。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
