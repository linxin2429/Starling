# Runbook · IotDeviceStatusStaleSpike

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
sum(increase(iot_device_status_events_total{result="stale"}[10m])) > 1000
  and sum(increase(iot_device_status_events_total{result="stale"}[10m])) > 0.5 * sum(increase(iot_device_status_events_total[10m]))
```

## 2. 含义

重复或过期事件在十分钟内超过一千条且占多数。

## 3. 影响

重复投递通常无害。若 epoch 回退，新连接可能持续显示为旧状态。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (result) (increase(iot_device_status_events_total[10m]))
```

按事件 ID 区分重投和新会话。比较同设备的 epoch、状态与事件时间，检查连接服务的 Valkey 恢复及单调序号生成。

## 6. 处置

1. 暂停回放旧批次，优先恢复单调的 epoch 源。不要批量清除 device_connectivity 或覆盖激活时间。
2. 修复序号持久化，按设备恢复高于历史水位的新会话。无法恢复时由接入与数据负责人对单设备制定有审计的纠偏方案。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

核对同一设备新会话的状态能推进，迟到事件没有覆盖新状态，stale 比例和重投恢复。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
