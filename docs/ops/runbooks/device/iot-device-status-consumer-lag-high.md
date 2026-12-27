# Runbook · IotDeviceStatusConsumerLagHigh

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
sum(max by (stream) (iot_mq_consumer_pending_messages{consumer="device-status"})) > 10000
```

## 2. 含义

各状态分区去重后的待拉取总数超过 10000 持续 5 分钟。

## 3. 影响

设备的在线状态和激活时间落后。长时间积压可能超过事件保留窗口。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
max by (stream) (iot_mq_consumer_pending_messages{consumer="device-status"})
max by (stream) (iot_mq_consumer_ack_pending_messages{consumer="device-status"})
max by (instance, pool) (iot_db_pool_acquired_conns{service="device"} / iot_db_pool_max_conns{service="device"})
histogram_quantile(0.99, sum by (le) (rate(iot_mq_handler_duration_seconds_bucket{consumer="device-status"}[5m])))
```

对照各分区待确认数、处理延迟、PG 业务池等待与死元组增长。区分单分区倾斜、消费者未创建和所有分区写入变慢。

## 6. 处置

1. 优先恢复 PG 写入，暂缓大批量导入。在评估业务池及 MaxAckPending 后恢复缺失副本，禁止清空流或跳过游标。
2. 检查连接池容量、锁等待和 autovacuum。每副本每分区同时处理 2 批、每批至多 100 条，业务池默认 24 连接。单分区待确认达到 1500 时会暂停拉取，PG 故障恢复后会自动消化积压。扩容前以 4 个副本的在途上限和可用数据库连接数核算，避免放大锁等待。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

每个分区积压连续下降并追平，待确认量与重投量回到正常区间，抽检设备状态时间。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
