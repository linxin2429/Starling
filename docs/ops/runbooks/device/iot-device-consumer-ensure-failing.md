# Runbook · IotDeviceConsumerEnsureFailing

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | critical |
| 路由 | 平台值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# critical，持续 5m
sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total{consumer=~"device-.*"}[2m])) > 0
```

## 2. 含义

一个或多个 durable 持续建立失败。

## 3. 影响

按消费者区分，可能中断状态同步、产品删除保护或任务推进。服务就绪不代表所有 durable 均正常。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (consumer, instance) (increase(iot_mq_consumer_ensure_errors_total{consumer=~"device-.*"}[2m]))
```

对照消费者名称和 stream。运行索引中的 nats status，核实八个分区、FilterSubject、AckWait 与创建权限，检查 NATS 的授权错误和连接状态。

## 6. 处置

1. 恢复服务账号的必要授权与缺失的流，保留原有 durable 游标。若任务消费受阻，暂停新批次。
2. 核实分区配置与 ACL 逐项匹配，在确认流配置差异后由部署流程运行 iotctl nats init。禁止将管理账号配置给 device。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

确认各分区和两个任务消费者均可拉取和确认，错误停止增长，积压没有继续上升。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
