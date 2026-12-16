# Runbook · IotDeviceRetainedUnderDeletedProduct

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | warning |
| 路由 | 平台值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# warning
sum(increase(iot_device_product_tombstone_retained_devices_total[1h])) > 0
```

## 2. 含义

产品已核实删除，仍存在早于竞态窗口的设备。

## 3. 影响

设备记录仍保留并占配额，认证上下文与设备身份查询按不存在处理。误删可能破坏追溯。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum(increase(iot_device_product_tombstone_retained_devices_total[1h]))
```

核对产品删除时间、设备创建时间和墓碑时间。检查是否有旧版 product 绕过真实计数。用下方只读查询确认受影响范围。

用授权的只读账号连接 iot_device，在 psql 设置已核实的 tenant_id 和 product_id 变量后执行。不得在告警系统贴出结果。

```sql
BEGIN READ ONLY;
SELECT set_config('app.tenant_id', :'tenant_id', true);
SELECT d.id, d.created_at, s.product_delete_time, s.tombstone_time
FROM device AS d
JOIN device_product_state AS s
  ON s.tenant_id = d.tenant_id AND s.product_id = d.product_id
WHERE d.tenant_id = :'tenant_id'::uuid AND d.product_id = :'product_id'::uuid
  AND s.tombstone_time IS NOT NULL AND d.deleted_at IS NULL
ORDER BY d.created_at, d.id LIMIT 100;
ROLLBACK;
```

## 6. 处置

1. 暂停该批产品的删除操作，保留审计。若删除来源异常，立即升级安全值班和产品负责人。
2. 由租户和产品负责人确认清单。仅对确认需要删除的设备使用授权的 DeleteDevice 接口逐台软删除并留审计。禁止物理删除、清除墓碑或直接改配额。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

按同一租户和产品复查剩余行、分组成员与用量。计数器是历史增量，不能用进程重启清零。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
