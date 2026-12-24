# Runbook · IotDeviceAuthContextBurst

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | info |
| 路由 | 安全值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# info
sum (increase(iot_device_auth_context_lookups_total[10m])) > 10000
  and sum (increase(iot_device_auth_context_lookups_total[10m]))
    > 10 * (sum (increase(iot_device_auth_context_lookups_total[1h] offset 10m)) / 6 or sum (increase(iot_device_auth_context_lookups_total[10m])) * 0)
```

## 2. 含义

认证上下文读取量超过前一小时十分钟均值的十倍和绝对门槛。

## 3. 影响

查询可返回认证材料。异常批量读取可能导致设备凭据暴露或耗尽内部连接池。

## 4. 严重级别与响应时限

info 交当班安全人员核实来源。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (result) (increase(iot_device_auth_context_lookups_total[10m]))
```

对照 connector 发布、重连规模与缓存复核量。首次接入或压测初期可能没有历史基线，冷启动时的快速回源会触发绝对阈值。确认场景与上线设备量相符，观察缓存预热后是否回落。大量 `not_found` 时重点检查名称枚举。查看服务签发方和实例来源，禁止抓取响应体。

```promql
sum by (result) (increase(iot_connector_connects_total[10m]))
sum by (result) (increase(iot_deviceclient_rechecks_total[10m]))
sum by (cache) (increase(iot_deviceclient_evictions_total[10m]))
```

## 6. 处置

1. 限制异常实例的请求，保留正常设备上线能力。无变更可解释时立即隔离该主体并交安全值班。
2. 修复客户端缓存或退避参数，泄露时按批准范围轮换服务签名密钥，并与租户协调受影响设备的凭据更新。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

对比获准请求数、设备上线量和未找到比例，确认只有预期调用方能获取认证材料。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
