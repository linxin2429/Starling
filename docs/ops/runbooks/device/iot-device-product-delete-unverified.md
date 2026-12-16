# Runbook · IotDeviceProductDeleteUnverified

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
sum(increase(iot_device_product_deletions_total{result="unverified"}[10m])) > 0
```

## 2. 含义

删除通知到达时，权威产品服务仍认可产品存在。

## 3. 影响

为保护现有设备，本次清理被拒绝。可能存在伪造、误发或错误的重放。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (result) (increase(iot_device_product_deletions_total[10m]))
```

区分 unverified 与暂时失败的 retry。核对源产品删除事务、事件租户和产品 ID，检查 DOMAIN 的发布身份和 data-api 重放审计。

## 6. 处置

1. 暂停可疑来源，隔离对应死信，保留相关产品和设备。不得为消除告警手工写入墓碑。
2. 修复发布者的事务和重放流程，限制发布权限。产品存在的消息不得重放，确认攻击时轮换相关账号。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

确认仍存在的产品没有墓碑，既有设备未被删除，后续合法通知能完成权威核实。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
