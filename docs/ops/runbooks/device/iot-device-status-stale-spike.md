# Runbook · IotDeviceStatusStaleSpike

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | warning |
| 路由 | 平台值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# warning
sum(increase(iot_device_status_events_total{state="online",result="stale"}[10m])) > 100
  and sum(increase(iot_device_status_events_total{state="online",result="stale"}[10m])) > 0.1 * sum(increase(iot_device_status_events_total{state="online"}[10m]))
```

## 2. 含义

十分钟内过期或重复上线事件超过 100 条且占全部上线事件的 10% 以上。新连接取代旧连接后会产生过期 OFFLINE，回收者也可能重复补发，这些记录不参与计算。

## 3. 影响

重复投递通常无害。若 epoch 回退，新连接可能持续显示为旧状态。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (state, result) (increase(iot_device_status_events_total[10m]))
sum(increase(iot_mq_replayed_messages_total{consumer="device-status"}[10m]))
sum(increase(iot_mq_redelivered_messages_total{consumer="device-status"}[10m]))
max by (stream) (iot_mq_consumer_pending_messages{consumer="device-status"})
```

1. 如果重放次数上升，核对 data-api 死信重放审计、时间和设备范围。如果重投次数上升且积压下降，核对 PostgreSQL 是否刚恢复。以上情形先等积压消化，抽检新会话能否正常推进。
2. 针对同一租户和设备，对照 `GET /api/v1/deviceSessions/{设备 ID}` 与 `GET /api/v1/devices/{设备 ID}` 返回的 epoch、连接时间与状态。查询 connector 恢复记录和 Valkey 主从时钟偏差。正常值约为 Unix 微秒数，短暂回退通常可在下一次重连时自行恢复。
3. 若数据库中的 epoch 远大于当前时间和新会话的 epoch，保留该状态行和对应事件的脱敏证据。排查伪造状态、恢复期间写入或失控的重放，先隔离异常发布方，确认不会再写入坏值。

## 6. 处置

优先恢复时钟、会话注册表与状态消费，暂停异常重放。只有确认已存 epoch 异常偏大、设备自动重连可用且数据与接入负责人已批准，才逐台处理。严禁整体清空状态表、重置 Valkey 计数器或覆盖设备激活时间。

在 `iot_device` 库的受控维护会话中，将 `tenant_id`、`device_id` 和 `bad_epoch` 设为已核实的 psql 变量。下面的删除同时比较租户、设备和旧 epoch，防止覆盖已恢复的会话。先留存查询结果，逐条核对返回值。

```sql
BEGIN;
SET LOCAL lock_timeout = '2s';
SELECT set_config('app.tenant_id', :'tenant_id', true);
SELECT id, tenant_id, device_id, state, epoch, change_time
  FROM device_connectivity
 WHERE tenant_id = :'tenant_id'::uuid AND device_id = :'device_id'::uuid
   AND epoch = :'bad_epoch'::bigint
 FOR UPDATE;
DELETE FROM device_connectivity
 WHERE tenant_id = :'tenant_id'::uuid AND device_id = :'device_id'::uuid
   AND epoch = :'bad_epoch'::bigint
 RETURNING id, device_id, state, epoch;
```

仅当返回一行且与审批记录一致时执行 `COMMIT;`，其他结果执行 `ROLLBACK;` 并重新核对。提交后通过授权管理客户端对同一设备发送 `POST /api/v1/deviceSessions/{设备 ID}:disconnect`，body 中使用新的 `requestId`。请求中断时用同一标识确认结果，节点回执超时先查会话，避免踢掉新连接。等待设备重连后核对新 ONLINE 已写入且 epoch 与当前会话一致。设备已离线时安排设备端主动重连。首台恢复后再处理下一台。

把操作者、审批、SQL 影响行数、踢线审计和核对结果写入事件记录。涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

核对同一设备新会话的状态能推进，迟到事件没有覆盖新状态，stale 比例和重投恢复。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
