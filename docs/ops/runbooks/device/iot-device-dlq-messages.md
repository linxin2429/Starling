# Runbook · IotDeviceDlqMessages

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
sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{svc="device"}[10m])) > 0
```

## 2. 含义

设备消费者收到永久错误或达到最大投递次数。

## 3. 影响

对应的状态、产品清理或任务步骤没有正常完成。不同消费者允许的补偿方式不同。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (consumer, reason) (increase(iot_mq_dlq_messages_total{svc="device"}[10m]))
```

按 consumer 和 reason 定位。核查 ce-type、租户、原始 subject 和消息 ID。先处理 PG、S3、产品服务等依赖故障，核实任务终态。

| 消费者 | 允许的补偿 |
|---|---|
| `device-status` | PG 恢复且事件可信时可按原分区重放，epoch 与状态秩保证幂等。后续状态也可纠正连接状态。 |
| `device-dom-product` | 只在原始删除已核实且依赖恢复后重放。产品仍存在时转交[删除核实手册](iot-device-product-delete-unverified.md)。 |
| `device-task-import` / `device-task-export` | 不重放。确认 FAILED，检查成功行与已生成文件后由发起人提交新任务。 |

## 6. 处置

1. 保留死信，禁止批量盲重放。可疑来源和租户不一致立即隔离，通知安全值班。按下表选择补偿方式。
2. 需要重放时通过受审计的 data-api 恢复原 subject 和事件身份。P1 只预留其授权，尚无该服务，登记待补偿项并由服务负责人批准处置，不用 iotctl 绕过。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

核对目标设备状态、产品墓碑或新任务结果，确认未重复创建或误删，死信不再增长。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
