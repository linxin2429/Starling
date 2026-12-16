# Runbook · IotDeviceRevocationPublishLag

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | critical |
| 路由 | 平台值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# critical，持续 2m
max(iot_mq_outbox_priority_lag_seconds{svc="device"}) > 10
```

## 2. 含义

设备禁用、删除或重置后的优先吊销事件持续延迟。

## 3. 影响

设备可能仍持有可用的旧会话。告警门槛为十秒持续两分钟，正常发布目标为五秒内。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
max by (instance) (iot_mq_outbox_priority_lag_seconds{svc="device"})
```

核对 outbox.device、优先主题 dom.device.device.access_revoked、发布错误和隔离记录，按租户审计确认最早受影响的吊销时间。

## 6. 处置

1. 立即停止非必要批量写入，恢复发布通道。通知接入负责人隔离风险设备、阻断旧会话并要求重新核验身份。P1 尚无接入服务，记录待核对的设备范围。
2. 恢复 relay 的优先配置与授权，按原事件身份处理隔离记录。核对吊销水位和设备 revision，禁止通过恢复旧凭据规避告警。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

优先记录全部发布且新事件延迟低于五秒。已有接入服务时确认旧会话断开与旧凭据被拒。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
