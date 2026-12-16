# Runbook · IotDeviceStatusInvalid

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
sum(increase(iot_device_status_events_total{result="invalid"}[10m])) > 0
```

## 2. 含义

消费到租户不一致或字段非法的状态事件。

## 3. 影响

非法事件进入死信，设备连接状态和首次激活时间可能无法及时反映真实情况。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (reason) (increase(iot_mq_dlq_messages_total{svc="device",consumer="device-status"}[10m]))
```

比对 ce-type、ce-tenant、分区、消息 ID 与生产者身份。核对处理方是否支持该事件版本，排除误授权和错误重放。

## 6. 处置

1. 暂停异常来源或重放批次，保留原始事件与审计记录。疑似伪造时立即通知安全值班。
2. 修复生产者字段映射和发布权限。租户冲突、来源不可信或永久非法的消息禁止重放。由可信生产者补发正确状态。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

按租户与设备核对最新有效 epoch 和状态，确认错误增量及同原因死信停止。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
