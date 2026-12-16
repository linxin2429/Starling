# Runbook · IotDeviceOutboxLagHigh

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | warning |
| 路由 | 平台值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# warning，持续 5m
max(iot_mq_outbox_lag_seconds{svc="device"}) > 60
```

## 2. 含义

最老的待发布事件延迟超过 60 秒并持续五分钟。

## 3. 影响

设备变更广播、审计与任务推进滞后。导入会集中产生事件，吊销延迟需要优先处置。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
max by (instance) (iot_mq_outbox_pending_records{svc="device"})
```

检查 outbox.device 的 leader 数和 NATS 连接，比较发布吞吐与设备创建速率，检查流容量和隔离记录。若优先队列同时延迟，按吊销手册处理。

## 6. 处置

1. 限制新导入、批量创建和非紧急导出，优先恢复 NATS 连通性与选主。保留数据库中的未发布记录。
2. 恢复 leader 租约权限、流容量和 relay 配置。按单条失败原因处理隔离记录，不得将未发布记录直接标为成功。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

待发布数持续回落，优先队列恢复，确认下游读到最新 revision。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
