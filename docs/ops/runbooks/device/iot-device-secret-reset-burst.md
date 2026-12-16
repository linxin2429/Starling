# Runbook · IotDeviceSecretResetBurst

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | warning |
| 路由 | 安全值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# warning
sum(increase(iot_device_secret_operations_total{op="reset"}[10m])) > 500
```

## 2. 含义

10 分钟内重置设备密钥超过 500 次。

## 3. 影响

原密钥失效会导致合法设备无法重连。异常重置可能造成批量接管。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (op) (increase(iot_device_secret_operations_total[10m]))
```

按租户、操作者和请求编号核对密钥重置审计，比较导入结束时间、授权工单与设备数。监控计数按设备累计，批量调用会一次增加多次。

## 6. 处置

1. 暂停相关批次。异常时冻结操作者的访问，撤销会话或应用凭据，立即通知安全值班与租户负责人。取证不记录密钥值。
2. 核对 credential_revision 与吊销事件。经租户确认后重新安全配发凭据，跟进接入侧断开旧会话，禁止恢复已暴露的旧密钥。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

确认优先 outbox 已清空，受影响设备可用新凭据连接，旧会话按预期吊销。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
